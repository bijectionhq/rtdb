//! The public opening and the separate erasable ciphertext in a placed log record.

#[allow(clippy::indexing_slicing, reason = "The tag scan proves both indices in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commitment_step;

use std::ops::ControlFlow;

use bytes::Bytes;
use commitment_step::Representation;
use crate::sealed_frame::{FrameProof, SealedFrame};
use crate::{log_address, writer_seal::WriterSeal};
use {logkeeper_proto::{AcceptedPage, Predecessor, SegmentRef}, logkeeper_contract::{BatchSeal, Lsn, PlainBatch, Record, Replication}};
use {rtdb_frame_evidence::frame_header::{CONTINUING_FRAME_OVERHEAD_MAX, FRAME_OVERHEAD_MAX, FrameAddress, RestoredControlFields}};
use rtdb_frame_evidence::frame_facts::VerifiedOpening;
use {rtdb_value::error::{Anomaly, Result}, rtdb_frame_evidence::frame_header::{FrameCoordinates, FrameHeader, FrameOpening, RestoredRecordOpening}};
use uuid::Uuid;
use super::{charge, frame_step, nomination_step::{Gap, Told, told}, packet};

type EncodeContinuing<'a> = &'a (dyn Fn([u8; 32]) -> Result<FrameHeader> + Sync);
type EncodeGenesis<'a> = &'a (dyn Fn([u8; 32]) -> Result<FrameHeader> + Sync);
type EncodeRestored<'a> = &'a (dyn Fn([u8; 32], [u8; 32]) -> Result<FrameHeader> + Sync);

/// One append's header builder, supplied by the appender and invoked with commitments from the sealed payload.
pub enum SealHeader<'a> {
    Continuing(EncodeContinuing<'a>),
    Genesis {
        encode: EncodeGenesis<'a>,
    },
    Restored {
        fields: RestoredControlFields,
        encode: EncodeRestored<'a>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OpeningPurpose {
    Read,
    OrderedReplay,
}

#[async_trait::async_trait]
pub trait RecordProtection: Send + Sync {

    fn coordinates(&self, header: &FrameHeader) -> Result<FrameCoordinates> { header.coordinates() }

    fn validate_retained_operation(
        &self, _: &rtdb_format_keys::log_record::Record, _: &FrameHeader, _: Lsn,
    ) -> Result<()> {
        Err(rtdb_format_keys::log_record::extension_unsupported())
    }

    async fn seal(
        &self, at: Lsn, address: FrameAddress, header: SealHeader<'_>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)>;

    async fn open(&self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], facts: &dyn rtdb_format_keys::log_record::RecordFacts, purpose: OpeningPurpose) -> Result<Option<Bytes>>;

    /// Recovers the keyless `RestoredRecordOpening` of a committed `Record::Restored` frame using its record key.
    async fn open_restore_opening(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], facts: &dyn rtdb_format_keys::log_record::RecordFacts,
    ) -> Result<Option<RestoredRecordOpening>>;

    /// Erases the frame that `released` lets go, whose keyring unit `opening` names (SHARD-v1 §11 F3).
    async fn puncture(&self, released: crate::ReleasedRecord, opening: &FrameOpening, sealed: &[u8], facts: &dyn rtdb_format_keys::log_record::RecordFacts) -> Result<()>;

    async fn fault(&self, segment: &SegmentRef, at: Lsn, seal: BatchSeal);

    /// Keeps both votes of `found` until an operator has seen them. The Beacon that shows them stands at `at`.
    async fn split_history(&self, at: Lsn, found: &rtdb_frame_evidence::frame_header::SplitHistory);
}

pub struct StoredFrame<'a> {
    pub opening: FrameOpening,
    pub ciphertext: &'a [u8],
}

impl<'a> StoredFrame<'a> {
    pub fn decode(bytes: &'a [u8]) -> Result<Self> {
        let (opening, ciphertext) = charge::stored(bytes).ok_or_else(invalid)?;
        Ok(Self { opening: FrameOpening::decode(opening)?, ciphertext })
    }

    pub(super) fn opened(bytes: &'a [u8]) -> Result<(Self, u64)> {
        let (retained, opening, ciphertext) = charge::accepted(bytes).ok_or_else(invalid)?;
        Ok((Self { opening: FrameOpening::decode(opening)?, ciphertext }, retained))
    }

    /// The encoded opening of a stored or an opened record.
    pub fn opening_bytes(bytes: &'a [u8]) -> Option<&'a [u8]> {
        match commitment_step::representation(bytes, charge::OPENED) {
            Representation::Opened => charge::accepted(bytes).map(|(_, opening, _)| opening),
            Representation::Stored => charge::stored(bytes).map(|(opening, _)| opening),
        }
    }

    pub fn opening(bytes: &'a [u8]) -> Result<FrameOpening> {
        let frame = match commitment_step::representation(bytes, charge::OPENED) {
            Representation::Opened => Self::opened(bytes)?.0,
            Representation::Stored => Self::decode(bytes)?,
        };
        Ok(frame.opening)
    }

    pub fn encode(&self) -> Result<Bytes> {
        self.encode_as(charge::RECORD)
    }

    pub(super) fn reopen(&self, retained: &[u8], plain: &[u8]) -> Result<Bytes> {
        let opening = self.opening.encode()?;
        charge::reopen(retained, &opening, plain, self.max_overhead()).map(Bytes::from).ok_or_else(invalid)
    }

    fn max_overhead(&self) -> usize {
        match &self.opening.header {
            header if header.is_genesis() => FRAME_OVERHEAD_MAX,
            FrameHeader::Continuing(_) if self.opening.header.idle_witness().is_some() => super::APPEND_BYTES,
            _ => CONTINUING_FRAME_OVERHEAD_MAX,
        }
    }

    fn encode_as(&self, prefix: &[u8]) -> Result<Bytes> {
        let opening = self.opening.encode()?;
        charge::pack(prefix, &opening, self.ciphertext, self.max_overhead()).map(Bytes::from).ok_or_else(invalid)
    }

    /// The stored and the opened copy of this frame, given out only if the stored one opens as this frame again.
    pub(super) fn encode_pair(&self, plain: &[u8]) -> Result<(Bytes, Bytes)> {
        let opening = self.opening.encode()?;
        if !rtdb_value::canonical::decodes_to(
            &self.opening, &opening, |bytes| FrameOpening::decode(bytes).ok(), |read, sealed| read == sealed,
        ) {
            return Err(invalid());
        }
        let (sealed, opened) = charge::pair(&opening, self.ciphertext, plain, self.max_overhead()).ok_or_else(invalid)?;
        Ok((sealed.into(), opened.into()))
    }
}

/// The hiding digest shared by every signed frame arm.
pub fn frame_digest(bytes: &[u8]) -> Result<[u8; 32]> {
    Ok(StoredFrame::opening(bytes)?.header.digest())
}

pub fn verify_opening(
    segment: &SegmentRef, page: &AcceptedPage, at: Lsn, replication: Replication,
) -> Result<VerifiedOpening> {
    let (record, batch) = accepted_row(page, segment, at).ok_or_else(invalid)?;
    let (_, opening, _) = verify_stored_frame(segment, at, record, batch, replication)?;
    Ok(opening)
}

pub(super) fn verify_stored_frame<'a>(
    segment: &SegmentRef, at: Lsn, record: &'a Record, batch: &PlainBatch, replication: Replication,
) -> Result<(&'a [u8], VerifiedOpening, logkeeper_contract::PlainCommitmentPath)> {
    let StoredFrame { opening, ciphertext } = StoredFrame::decode(&record.bytes)?;
    let path = batch.path(at).ok_or_else(invalid)?;
    let commit = opening.commitment()?;
    if !segment.consistent() || commit != record.plain_commit || batch.commit(at) != Some(commit) {
        return Err(invalid());
    }
    let verified = VerifiedOpening::verify(at, opening, &segment.genesis, &batch.seal(), &path, replication).map_err(|_| invalid())?;
    Ok((ciphertext, verified, path))
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_OPENING, "Invalid committed log frame opening")
}

enum FrameBatchError {
    Keeper(logkeeper_proto::Cause),
    Opening(Anomaly),
}

impl From<Anomaly> for FrameBatchError {
    fn from(error: Anomaly) -> Self { Self::Opening(error) }
}

impl FrameBatchError {
    fn anomaly(self) -> Anomaly {
        match self {
            Self::Keeper(refusal) => crate::log_anomaly(refusal),
            Self::Opening(error) => error,
        }
    }
}

impl From<packet::Issue> for FrameBatchError {
    fn from(issue: packet::Issue) -> Self {
        match issue {
            // A weaker quorum cannot supply NotFound evidence for a retained read.
            packet::Issue::Weaker => Self::Keeper(logkeeper_proto::Cause::Busy),
            packet::Issue::Malformed => Self::Opening(invalid()),
        }
    }
}

/// The row at `at` and the packet that admitted it, if `page` is a page of `segment` that holds it.
pub(super) fn accepted_row<'a>(page: &'a AcceptedPage, segment: &SegmentRef, at: Lsn) -> Option<(&'a Record, &'a PlainBatch)> {
    let row = commitment_step::accepted_index(
        commitment_step::page_segment(page.segment.0, segment.id.0),
        packet::row(page.from.0, at.0, page.records.len()),
    )?;
    Some((&page.records.get(row)?.1, page.packet(at)?))
}

fn frame_retry(segment_end: Option<Lsn>, refusal: &logkeeper_proto::Cause, at: Lsn) -> bool {
    use logkeeper_proto::Cause;

    frame_step::asks_again(segment_end.is_some(), match refusal {
        Cause::NotFound | Cause::Uncommitted { .. } => frame_step::Withheld::Missing,
        Cause::Trimmed { base } => frame_step::Withheld::Trimmed(base.0),
        _ => frame_step::Withheld::Other,
    }, at.0)
}

impl crate::DatabaseLog {
    async fn step_predecessor_for_birth(
        &self, current: &SegmentRef,
    ) -> Result<Option<(SegmentRef, Lsn)>> {
        match self.predecessor_evidence(current).await.map_err(crate::log_anomaly)? {
            crate::HistoryHolding::Segment { segment, end } => {
                let last = commitment_step::predecessor_end(end.map(|at| at.0), current.genesis.predecessor_end().0);
                Ok(Some((segment, Lsn(last))))
            }
            crate::HistoryHolding::Released(_) => Ok(None),
            crate::HistoryHolding::Lost(loss) => Err(loss.into_anomaly()),
        }
    }

    /// The first segment of this log, with the end of it that its successor fixed. `None` when that segment was released.
    async fn first_segment(&self, head: &logkeeper_proto::Head) -> Result<Option<(SegmentRef, Option<Lsn>)>> {
        let mut segment = head.segment().map(|seg| (seg, None));
        while let Some((current, end)) = segment {
            if matches!(current.genesis.predecessor, Predecessor::Empty { .. }) { return Ok(Some((current, end))); }
            segment = self.step_predecessor_for_birth(&current).await?.map(|(older, end)| (older, Some(end)));
        }
        Ok(None)
    }

    async fn retained_birth(
        &self, current: &SegmentRef, end: Option<Lsn>,
    ) -> Result<Option<crate::sealed_frame::SealedBirth>> {
        match self.retained_frame_batch(current, current.genesis.base, end).await? {
            crate::HistoryRead::Held(batch) => crate::sealed_frame::SealedBirth::from_batch(batch).map(Some),
            crate::HistoryRead::Uncommitted | crate::HistoryRead::Released(_) => Ok(None),
            crate::HistoryRead::Lost(loss) => Err(loss.into_anomaly()),
        }
    }

    /// The signed birth of this log, `None` while it is not committed or after it was released. The first batch of a log
    /// is its birth, so one that does not verify as a birth is refused and never read as a log without one.
    pub async fn birth_evidence(&self, head: &logkeeper_proto::Head) -> Result<Option<crate::sealed_frame::SealedBirth>> {
        if let Some(registers) = self.scoped_heads() {
            return registers.birth(&self.db).await.map_err(crate::log_anomaly);
        }
        let Some((first, end)) = self.first_segment(head).await? else { return Ok(None) };
        self.retained_birth(&first, end).await
    }

    /// The signed birth of a log that began as a fork. The first segment is the same for every log and only its first frame
    /// says how the log began, so a frame that can't be read is an error and never a log that is no fork.
    pub async fn fork_birth_evidence(&self, head: &logkeeper_proto::Head) -> Result<Option<crate::sealed_frame::SealedBirth>> {
        if let Some(registers) = self.scoped_heads() {
            return registers.fork_birth(&self.db).await.map_err(crate::log_anomaly);
        }
        let Some((first, _)) = self.first_segment(head).await? else { return Ok(None) };
        let birth = crate::sealed_frame::SealedBirth::from_batch(self.frame_batch(&first, first.genesis.base).await?)?;
        Ok(birth.is_forked().then_some(birth))
    }

    pub async fn frame_batch(&self, segment: &SegmentRef, at: Lsn) -> Result<crate::sealed_frame::SealedFrames> {
        self.open_frame_batch(segment, at, None).await.map_err(FrameBatchError::anomaly)
    }

    /// Opens an acknowledged append's selected opening after its commit reaches the reader's quorum.
    /// The append acknowledgement can precede the writer's commit beacon.
    pub async fn acknowledged_frame(
        &self, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>,
    ) -> Result<crate::HistoryRead<SealedFrame>> {
        let mut backoff = crate::retry::Backoff::new();
        loop {
            match self.open_frame_point(segment, at, segment_end).await {
                Ok(batch) => return Ok(crate::HistoryRead::Held(batch)),
                Err(FrameBatchError::Keeper(refusal)) => {
                    if frame_retry(segment_end, &refusal, at) && backoff.pause(self.monotonic.as_ref()).await {
                        continue;
                    }
                    return self.classify_unpinned_frame_batch_refusal(segment, at, segment_end, refusal)
                        .await
                        .map_err(crate::log_anomaly);
                }
                Err(FrameBatchError::Opening(error)) => return Err(error),
            }
        }
    }

    /// Opens a frame using only the segment chain and keeper bound selected by `observed`.
    pub async fn observed_frame(
        &self, observed: &crate::scoped_head::HeadObservation, at: Lsn,
    ) -> Result<crate::HistoryRead<SealedFrame>> {
        observed.require_source(&self.db, self.scoped_heads().map(std::sync::Arc::as_ref)).map_err(crate::log_error)?;
        match self.segment_holding_from(&observed.head.value, at).await.map_err(crate::log_error)? {
            crate::HistoryHolding::Segment { segment, end } => self.retained_frame_pinned(&segment, at, end).await,
            crate::HistoryHolding::Released(release) => Ok(crate::HistoryRead::Released(release)),
            crate::HistoryHolding::Lost(loss) => Ok(crate::HistoryRead::Lost(loss)),
        }
    }

    /// Reads the original frame batch while the segment still retains it, preserving authentic release vs explicit loss.
    pub async fn retained_frame_batch(
        &self, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>,
    ) -> Result<crate::HistoryRead<crate::sealed_frame::SealedFrames>> {
        match self.open_frame_batch(segment, at, segment_end).await {
            Ok(batch) => Ok(crate::HistoryRead::Held(batch)),
            Err(FrameBatchError::Keeper(refusal)) => {
                self.classify_unpinned_frame_batch_refusal(segment, at, segment_end, refusal)
                    .await
                    .map_err(crate::log_anomaly)
            }
            Err(FrameBatchError::Opening(error)) => Err(error),
        }
    }

    /// Reads the original frame while the segment still retains it, preserving authentic release vs explicit loss.
    pub async fn retained_frame(
        &self, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>,
    ) -> Result<crate::HistoryRead<SealedFrame>> {
        match self.open_frame_point(segment, at, segment_end).await {
            Ok(batch) => Ok(crate::HistoryRead::Held(batch)),
            Err(FrameBatchError::Keeper(refusal)) => {
                self.classify_unpinned_frame_batch_refusal(segment, at, segment_end, refusal)
                    .await
                    .map_err(crate::log_anomaly)
            }
            Err(FrameBatchError::Opening(error)) => Err(error),
        }
    }

    async fn retained_frame_pinned(
        &self, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>,
    ) -> Result<crate::HistoryRead<SealedFrame>> {
        match self.open_frame_point(segment, at, segment_end).await {
            Ok(batch) => Ok(crate::HistoryRead::Held(batch)),
            Err(FrameBatchError::Keeper(refusal)) => {
                self.classify_segment_read_refusal(segment, at, segment_end, refusal)
                    .await
                    .map_err(crate::log_anomaly)
            }
            Err(FrameBatchError::Opening(error)) => Err(error),
        }
    }

    async fn classify_unpinned_frame_batch_refusal<T>(
        &self, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>, refusal: logkeeper_proto::Cause,
    ) -> logkeeper_proto::ReadResult<crate::HistoryRead<T>> {
        if segment_end.is_none() && matches!(refusal, logkeeper_proto::Cause::Punctured | logkeeper_proto::Cause::Lapsed) {
            return self.classify_active_puncture(segment, at, refusal).await;
        }
        self.classify_segment_read_refusal(segment, at, segment_end, refusal).await
    }

    /// The stale stand still has the nominated genesis even if keepers no longer do.
    /// Walk from a single fresh authority, checking every intervening fence, to the end that the decided
    /// `tombstoned` refusal (`Punctured` or `Lapsed`, as the reader judged it) is then classified at.
    /// Where a segment on the way is gone, that gap answers only for the positions that it reaches.
    async fn classify_active_puncture<T>(
        &self, segment: &SegmentRef, at: Lsn, tombstoned: logkeeper_proto::Cause,
    ) -> logkeeper_proto::ReadResult<crate::HistoryRead<T>> {
        use {logkeeper_contract::CheckpointEvidence, logkeeper_proto::{Head, Cause}};

        logkeeper_proto::Cause::refuse_other(self.verifier.now().replication(), segment.members())?;
        if at < segment.genesis.base || !segment.genesis.well_formed_with_replication(self.verifier.now().replication()) {
            return Err(Cause::Corrupted);
        }
        let head = self.head().await?;
        self.check_head(&head.value)?;
        match head.value {
            Head::Sealed { cut, proof } => {
                let checkpoint = proof.checkpoint().map(|cp| (
                    matches!(&cp.evidence, CheckpointEvidence::Sealed { .. }),
                    cp.genesis() == &segment.genesis.header(), cp.through.0,
                ));
                let end = frame_step::sealed_puncture_step(checkpoint, cut.through.0).ok_or_else(|| tombstoned.clone())?;
                self.closed_puncture(segment, at, Lsn(end), tombstoned).await
            }
            Head::Open { segment: id, writer, genesis } => {
                if !frame_step::hot_source(id.0, genesis.id().0, writer == genesis.writer, log_address::names(&genesis.log_ref, &self.db)) {
                    return Err(Cause::Corrupted);
                }
                self.walk_puncture(SegmentRef::new(genesis), segment, at, tombstoned).await
            }
            Head::Ended { .. } => Err(tombstoned),
        }
    }

    async fn walk_puncture<T>(
        &self, mut current: SegmentRef, segment: &SegmentRef, at: Lsn, tombstoned: logkeeper_proto::Cause,
    ) -> logkeeper_proto::ReadResult<crate::HistoryRead<T>> {
        use crate::segment_continuity::SegmentContinuation;
        use frame_step::{Link, Walk};

        let mut visited = std::collections::BTreeSet::new();
        loop {
            let link = match &current.genesis.predecessor {
                Predecessor::Segment { id, base, .. } => Link::Segment(id.0, base.0),
                Predecessor::Checkpoint(_) => Link::Checkpoint,
                Predecessor::Empty { .. } => Link::Empty,
            };
            match frame_step::puncture_step(
                current.id.0, segment.id.0, current.genesis.base.0, at.0, visited.insert(current.id), link,
            ) {
                Walk::Refused => return Err(tombstoned),
                Walk::Cycle => return Err(logkeeper_proto::Cause::Corrupted),
                Walk::Fence => {
                    let fenced = current.genesis.continuation_of(&segment.genesis, None, Some(self.verifier.as_ref()))
                        .map_err(|_| tombstoned.clone())?;
                    return self.closed_puncture(segment, at, fenced.last, tombstoned).await;
                }
                Walk::Read(base) => match self.puncture_predecessor(&current, at, base, &tombstoned).await? {
                    ControlFlow::Continue(prior) => current = prior,
                    ControlFlow::Break(answer) => return Ok(answer),
                },
            }
        }
    }

    async fn puncture_predecessor<T>(
        &self, current: &SegmentRef, at: Lsn, base: u64, tombstoned: &logkeeper_proto::Cause,
    ) -> logkeeper_proto::ReadResult<ControlFlow<crate::HistoryRead<T>, SegmentRef>> {
        use crate::segment_continuity::SegmentContinuation;
        use logkeeper_proto::Cause;

        let dropped = matches!(tombstoned, Cause::Punctured);
        match self.predecessor_evidence(current).await? {
            crate::HistoryHolding::Segment { segment: prior, .. } => {
                if !prior.consistent() { return Err(Cause::Corrupted); }
                current.genesis.continuation_of(&prior.genesis, None, Some(self.verifier.as_ref()))
                    .map_err(|_| Cause::Corrupted)?;
                Ok(ControlFlow::Continue(prior))
            }
            crate::HistoryHolding::Lost(loss) => match told(at.0, dropped, Gap::Lost(base)) {
                Told::Lost => Ok(ControlFlow::Break(crate::HistoryRead::Lost(loss))),
                Told::Released | Told::Refused => Err(tombstoned.clone()),
            },
            crate::HistoryHolding::Released(release) => {
                let (crate::HistoryRelease::BeforeChain { through }
                    | crate::HistoryRelease::Trimmed { through }
                    | crate::HistoryRelease::Dropped { through, .. }) = release;
                match told(at.0, dropped, Gap::Released(through.0)) {
                    Told::Released => Ok(ControlFlow::Break(crate::HistoryRead::Released(release))),
                    Told::Lost | Told::Refused => Err(tombstoned.clone()),
                }
            }
        }
    }

    async fn closed_puncture<T>(
        &self, segment: &SegmentRef, at: Lsn, end: Lsn, tombstoned: logkeeper_proto::Cause,
    ) -> logkeeper_proto::ReadResult<crate::HistoryRead<T>> {
        if !frame_step::closed_over(at.0, end.0, segment.genesis.last_allowed.0) { return Err(tombstoned); }
        self.classify_segment_read_refusal(segment, at, Some(end), tombstoned).await
    }

    async fn open_frame_point(&self, segment: &SegmentRef, at: Lsn, end: Option<Lsn>)
        -> std::result::Result<SealedFrame, FrameBatchError>
    {
        if !segment.consistent() || !log_address::names(&segment.genesis.log_ref, &self.db)
            || !segment.genesis.verify_kept_writer_binding(self.verifier.as_ref())
        {
            return Err(invalid().into());
        }
        let page = self.committed_page(segment, at).await?;
        let (record, batch) = accepted_row(&page, segment, at).ok_or_else(invalid)?;
        let seal = batch.seal();
        if !packet::within_fence(seal.last.0, end.map(|end| end.0)) { return Err(invalid().into()); }
        packet::page(packet::Request { from: at.0, limit: 1 }, seal.last.0, page.committed.0, page.from.0, page.records.len())?;
        let replication = self.verifier.now().replication();
        let (_, verified, path) = verify_stored_frame(segment, at, record, batch, replication)?;
        Ok(SealedFrame {
            witness: WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) },
            frame: FrameProof::new(verified.into_opening(), path, replication),
            commit: Default::default(),
        })
    }

    /// The first lookup has no packet yet. Preserve the observed end for the history reader.
    async fn committed_page(&self, segment: &SegmentRef, at: Lsn)
        -> std::result::Result<AcceptedPage, FrameBatchError>
    {
        let page = self.segments().read(segment, at, 1).await.map_err(FrameBatchError::Keeper)?;
        match frame_step::page(page.segment.0, page.from.0, page.committed.0, segment.id.0, at.0) {
            frame_step::Page::Holds => Ok(page),
            frame_step::Page::NotYet => Err(FrameBatchError::Keeper(logkeeper_proto::Cause::Uncommitted { commit: page.committed })),
            frame_step::Page::Foreign => Err(invalid().into()),
        }
    }

    async fn open_frame_batch(&self, segment: &SegmentRef, at: Lsn, end: Option<Lsn>)
        -> std::result::Result<crate::sealed_frame::SealedFrames, FrameBatchError>
    {
        use crate::sealed_frame::SealedFrames;

        if !segment.consistent() || !log_address::names(&segment.genesis.log_ref, &self.db)
            || !segment.genesis.verify_kept_writer_binding(self.verifier.as_ref())
        {
            return Err(invalid().into());
        }

        let page = self.committed_page(segment, at).await?;
        let batch = page.packet(at).ok_or_else(invalid)?.clone();
        let seal = batch.seal();
        if !packet::within_fence(seal.last.0, end.map(|end| end.0)) { return Err(invalid().into()); }
        let count = batch.commits().len();
        let openings = self.packet_openings(segment, at, page, &seal, count).await?;
        let witness = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
        Ok(SealedFrames::from_validated(witness, openings, &batch, self.verifier.now().replication())?)
    }

    async fn packet_openings(
        &self, segment: &SegmentRef, at: Lsn, page: AcceptedPage, seal: &BatchSeal, count: usize,
    ) -> std::result::Result<Vec<FrameOpening>, FrameBatchError> {
        let mut held = packet::first_page(seal.previous_last.0, at.0, page);
        let mut openings = Vec::with_capacity(count);
        while let Some(request) = packet::next(seal.previous_last.0, seal.last.0, count, openings.len())? {
            let page = match held.take() {
                Some(page) => page,
                None => self.segments().read(segment, Lsn(request.from), request.limit).await.map_err(FrameBatchError::Keeper)?,
            };
            if !commitment_step::page_segment(page.segment.0, segment.id.0) { return Err(invalid().into()); }
            packet::page(request, seal.last.0, page.committed.0, page.from.0, page.records.len())?;
            openings = packet::append(openings, page.into_records(), |record| -> Result<FrameOpening> {
                let opening = StoredFrame::decode(&record.bytes)?.opening;
                if opening.commitment()? != record.plain_commit { return Err(invalid()); }
                Ok(opening)
            })?;
        }
        Ok(openings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::{
        lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth, LossStart},
    };
    use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut};
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn a_stale_read_keeps_the_installed_identity_and_exact_position() {
        assert!(frame_step::sealed_cut(true, true, 6, 6));
        assert!(!frame_step::sealed_cut(false, true, 6, 6));
        assert!(!frame_step::sealed_cut(true, false, 6, 6));
        assert!(!frame_step::sealed_cut(true, true, 6, 7));
        assert!(frame_step::hot_source(4, 4, true, true));
        assert!(!frame_step::hot_source(5, 4, true, true));
        assert!(!frame_step::hot_source(4, 4, false, true));
        assert!(!frame_step::hot_source(4, 4, true, false));
        assert!(frame_step::birth_page(4, 6, 4, 6));
        assert!(!frame_step::birth_page(5, 6, 4, 6));
        assert!(!frame_step::birth_page(4, 7, 4, 6));
    }

    #[test]
    fn a_foreign_page_cannot_report_commitment_or_delay() {
        use frame_step::Page;
        assert!(matches!(frame_step::page(4, 6, 6, 4, 6), Page::Holds));
        assert!(matches!(frame_step::page(4, 6, 5, 4, 6), Page::NotYet));
        assert!(matches!(frame_step::page(5, 6, 6, 4, 6), Page::Foreign));
        assert!(matches!(frame_step::page(4, 7, 5, 4, 6), Page::Foreign));
    }

    #[test]
    fn only_a_packet_start_can_supply_the_first_page_under_a_covering_fence() {
        let last = u64::MAX;
        assert!(packet::within_fence(last, None));
        assert!(packet::within_fence(last, Some(last)));
        assert!(!packet::within_fence(last, Some(last - 1)));
        assert_eq!(packet::first_page(last - 1, last, 42), Some(42));
        assert_eq!(packet::first_page(last - 2, last, 42), None);
        assert_eq!(packet::first_page(last, 0, 42), None);
        assert_eq!(packet::first_page(0, 0, 42), None);
    }

    #[test]
    fn packet_page_keeps_short_prefixes_and_refuses_missing_or_surplus_rows() {
        let check = |committed, from, count| {
            packet::page(packet::Request { from: 4, limit: 3 }, 6, committed, from, count).map_err(FrameBatchError::from)
        };
        assert!(check(6, 4, 1).is_ok());
        assert!(check(9, 4, 3).is_ok());
        for (from, count) in [(4, 0), (5, 1), (3, 2), (4, 4)] {
            assert!(matches!(check(9, from, count), Err(FrameBatchError::Opening(_))));
        }
        for (committed, count) in [(3, 0), (5, 2), (5, 4)] {
            assert!(matches!(check(committed, 4, count),
                Err(FrameBatchError::Keeper(logkeeper_proto::Cause::Busy))));
        }
        let end = u64::MAX;
        assert!(packet::page(packet::Request { from: end, limit: 1 }, end, end, end, 1).is_ok());
        assert!(matches!(packet::page(packet::Request { from: 4, limit: 1 }, 6, 6, 4, 2), Err(packet::Issue::Malformed)));
    }

    #[test]
    fn a_packet_page_appends_in_order_or_returns_the_first_decode_error() {
        let decode = |result: std::result::Result<u64, u64>| result;
        let prior = vec![40, 50];
        let ok = vec![(6, Ok(60)), (7, Ok(70))];
        assert_eq!(packet::append(prior.clone(), ok, decode), Ok(vec![40, 50, 60, 70]));
        let bad = vec![(6, Ok(60)), (7, Err(7)), (8, Err(8))];
        assert_eq!(packet::append(prior, bad, decode), Err(7));
    }

    #[test]
    fn packet_reads_stop_at_the_signed_end_even_without_a_successor() {
        let end = u64::MAX;
        assert!(matches!(packet::next(end - 2, end, 2, 1),
            Ok(Some(packet::Request { from: u64::MAX, limit: 1 }))));
        assert!(matches!(packet::next(end - 2, end, 2, 2), Ok(None)));
        for (previous, count, opened) in [(end, 0, 0), (end, 1, 0), (end - 2, 1, 0), (end - 2, 2, 3)] {
            assert!(matches!(packet::next(previous, end, count, opened), Err(packet::Issue::Malformed)));
        }
    }

}

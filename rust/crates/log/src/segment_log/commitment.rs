//! The public opening and the separate erasable ciphertext in a placed log record.

#[allow(clippy::indexing_slicing, reason = "The tag scan proves both indices in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commitment_step;

use bytes::Bytes;
use commitment_step::{BirthRead, Representation};
use crate::sealed_frame::{FrameProof, SealedFrame};
use crate::writer_seal::WriterSeal;
use logkeeper_contract::{AcceptedPage, BatchSeal, Lsn, PlainBatch, Record, Replication, SegmentRef};
use rtdb_history::{
    fork_scope::ForkScopeFilter,
    frame_header::{
        CONTINUING_FRAME_OVERHEAD_MAX, FRAME_OVERHEAD_MAX, FrameAddress, RestoredControlFields,
    },
    lineage::FilterDigest,
};
use rtdb_history::frame_facts::VerifiedOpening;
use {rtdb_value::error::{Anomaly, Result}, rtdb_history::frame_header::{FrameCoordinates, FrameHeader, FrameOpening, RestoredRecordOpening}};
use uuid::Uuid;
use super::{charge, frame_step, nomination_step::{Gap, Told, told}, packet};

type EncodeContinuing<'a> = &'a (dyn Fn([u8; 32]) -> Result<FrameHeader> + Sync);
type EncodeGenesis<'a> = &'a (dyn Fn([u8; 32], Option<FilterDigest>) -> Result<FrameHeader> + Sync);
type EncodeRestored<'a> = &'a (dyn Fn([u8; 32], [u8; 32]) -> Result<FrameHeader> + Sync);

/// One append's header builder, supplied by the appender and invoked with commitments from the sealed payload.
pub enum SealHeader<'a> {
    Continuing(EncodeContinuing<'a>),
    Genesis {
        filter: Option<(&'a ForkScopeFilter, &'a [u8])>,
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
        &self, _: &rtdb_format::log_record::Record, _: &FrameHeader, _: Lsn,
    ) -> Result<()> {
        Err(rtdb_format::log_record::extension_unsupported())
    }

    async fn seal(
        &self, at: Lsn, address: FrameAddress, header: SealHeader<'_>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)>;

    async fn open(&self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], facts: &dyn rtdb_format::log_record::RecordFacts, purpose: OpeningPurpose) -> Result<Option<Bytes>>;

    /// Recovers the keyless `RestoredRecordOpening` of a committed `Record::Restored` frame using its record key.
    async fn open_restore_opening(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], facts: &dyn rtdb_format::log_record::RecordFacts,
    ) -> Result<Option<RestoredRecordOpening>>;

    /// Erases the frame that `released` lets go, whose keyring unit `opening` names (SHARD-v1 §11 F3).
    async fn puncture(&self, released: crate::ReleasedRecord, opening: &FrameOpening, sealed: &[u8], facts: &dyn rtdb_format::log_record::RecordFacts) -> Result<()>;

    async fn fault(&self, segment: &SegmentRef, at: Lsn, seal: BatchSeal);

    /// Keeps both votes of `found` until an operator has seen them. The Beacon that shows them stands at `at`.
    async fn split_history(&self, at: Lsn, found: &rtdb_history::frame_header::SplitHistory);
}

pub struct StoredFrame<'a> {
    pub opening: FrameOpening,
    pub ciphertext: &'a [u8],
}

impl<'a> StoredFrame<'a> {
    pub(crate) fn bound_segment(bytes: &'a [u8]) -> Option<Result<logkeeper_contract::SegmentId>> {
        commitment_step::record_family(bytes, charge::RECORD).then(|| Self::decode(bytes).map(|stored| stored.opening.header.segment()))
    }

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
    Keeper(logkeeper_contract::Refusal),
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
            packet::Issue::Weaker => Self::Keeper(logkeeper_contract::Refusal::Busy),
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

    async fn retained_birth(
        &self, current: &SegmentRef, end: Option<Lsn>,
    ) -> Result<Option<crate::sealed_frame::SealedBirth>> {
        match self.retained_frame_batch(current, current.genesis.base, end).await? {
            crate::HistoryRead::Held(batch) => crate::sealed_frame::SealedBirth::from_batch(batch).map(Some),
            crate::HistoryRead::Uncommitted | crate::HistoryRead::Released(_) => Ok(None),
            crate::HistoryRead::Lost(loss) => Err(loss.into_anomaly()),
        }
    }

    /// The signed birth of this log, `None` while it is not committed or after it was released. The first batch of a log that
    /// began empty is its birth, so one that does not verify as a birth is refused and never read as a log without one.
    pub async fn birth_evidence(&self, head: &logkeeper_contract::Head) -> Result<Option<crate::sealed_frame::SealedBirth>> {
        use logkeeper_contract::{Predecessor, RootBasis};
        use crate::sealed_frame::SealedBirth;

        if let Some(registers) = self.scoped_heads() {
            return registers.birth(&self.db).await.map_err(crate::log_anomaly);
        }
        let mut segment = head.segment().map(|seg| (seg, None::<Lsn>));
        while let Some((current, segment_end)) = segment {
            let predecessor = &current.genesis.predecessor;
            let fork = matches!(predecessor, Predecessor::Root { basis: RootBasis::Fork { .. }, .. });
            match commitment_step::birth_read(fork, matches!(predecessor, Predecessor::Empty)) {
                BirthRead::Fork => return SealedBirth::from_batch(self.frame_batch(&current, current.genesis.base).await?).map(Some),
                BirthRead::Retained => return self.retained_birth(&current, segment_end).await,
                BirthRead::Earlier => {}
            }
            segment = self.step_predecessor_for_birth(&current).await?.map(|(older, end)| (older, Some(end)));
        }
        Ok(None)
    }

    pub async fn fork_birth_evidence(&self, head: &logkeeper_contract::Head) -> Result<Option<crate::sealed_frame::SealedBirth>> {
        use logkeeper_contract::{Predecessor, RootBasis};
        use crate::sealed_frame::SealedBirth;

        if let Some(registers) = self.scoped_heads() {
            return registers.fork_birth(&self.db).await.map_err(crate::log_anomaly);
        }
        let mut segment = head.segment();
        while let Some(current) = segment {
            if matches!(&current.genesis.predecessor, Predecessor::Root { basis: RootBasis::Fork { .. }, .. }) {
                return SealedBirth::from_batch(self.frame_batch(&current, current.genesis.base).await?).map(Some);
            }
            segment = self.step_predecessor_for_birth(&current).await?.map(|(older, _)| older);
        }
        Ok(None)
    }

    pub async fn fork_birth_ciphertext(&self) -> Result<Option<(crate::sealed_frame::SealedBirth, Bytes)>> {
        let Some(registers) = self.scoped_heads() else { return Ok(None); };
        let Some(birth) = registers.fork_birth(&self.db).await.map_err(crate::log_anomaly)? else { return Ok(None); };
        if !birth.frame.opening.header.birth().is_some_and(|birth| birth.filter_digest().is_some()) {
            return Ok(None);
        }
        let segment = SegmentRef::new(birth.witness.genesis.clone());
        let at = segment.genesis.base;
        let page = match self.segments().read(&segment, at, 1).await {
            Ok(page) => page,
            Err(refusal) => {
                // The birth segment may be the active hot segment or a fenced older segment.
                let segment_end = match self.head().await {
                    Ok(head) if head.value.segment().is_some_and(|hot| hot.id == segment.id) => None,
                    Ok(_) => Some(at),
                    Err(error) => return Err(crate::log_anomaly(error)),
                };
                return self.classify_segment_read_refusal::<(crate::sealed_frame::SealedBirth, Bytes)>(&segment, at, segment_end, refusal)
                    .await
                    .map_err(crate::log_anomaly)?
                    .into_option_or_loss();
            }
        };
        if !frame_step::birth_page(page.segment.0, page.from.0, segment.id.0, at.0) { return Err(invalid()); }
        if page.committed < at { return Err(crate::log_anomaly(logkeeper_contract::Refusal::Busy)); }
        let (_, record) = page.records.first().ok_or_else(invalid)?;
        let frame = StoredFrame::decode(&record.bytes)?;
        if frame.opening != birth.frame.opening || record.plain_commit != birth.frame.opening.commitment()? {
            return Err(invalid());
        }
        Ok(Some((birth, record.bytes.slice_ref(frame.ciphertext))))
    }

    pub async fn frame_batch(&self, segment: &SegmentRef, at: Lsn) -> Result<crate::sealed_frame::SealedFrames> {
        self.open_frame_batch(segment, at, None).await.map_err(FrameBatchError::anomaly)
    }

    /// Opens an acknowledged append's selected opening after its commit reaches the reader's quorum.
    /// The append acknowledgement can precede the writer's commit beacon.
    pub async fn acknowledged_frame(
        &self, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>,
    ) -> Result<crate::HistoryRead<SealedFrame>> {
        use logkeeper_contract::Refusal;

        let mut backoff = crate::retry::Backoff::new();
        loop {
            match self.open_frame_point(segment, at, segment_end).await {
                Ok(batch) => return Ok(crate::HistoryRead::Held(batch)),
                Err(FrameBatchError::Keeper(refusal)) if frame_step::asks_again(segment_end.is_some(), match &refusal {
                    Refusal::NotFound | Refusal::Uncommitted { .. } => frame_step::Withheld::Missing,
                    Refusal::Trimmed { base } => frame_step::Withheld::Trimmed(base.0),
                    _ => frame_step::Withheld::Other,
                }, at.0)
                    && backoff.pause(self.monotonic.as_ref()).await => {}
                Err(FrameBatchError::Keeper(refusal)) => {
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
        observed.with_seal_read(async {
            match self.segment_holding_from(&observed.head.value, at).await.map_err(crate::log_error)? {
                crate::HistoryHolding::Segment { segment, end } => self.retained_frame_pinned(&segment, at, end).await,
                crate::HistoryHolding::Released(release) => Ok(crate::HistoryRead::Released(release)),
                crate::HistoryHolding::Lost(loss) => Ok(crate::HistoryRead::Lost(loss)),
            }
        }).await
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
        &self, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>, refusal: logkeeper_contract::Refusal,
    ) -> logkeeper_contract::ReadResult<crate::HistoryRead<T>> {
        if segment_end.is_none() && matches!(refusal, logkeeper_contract::Refusal::Punctured | logkeeper_contract::Refusal::Lapsed) {
            return self.classify_active_puncture(segment, at, refusal).await;
        }
        self.classify_segment_read_refusal(segment, at, segment_end, refusal).await
    }

    /// The stale stand still has the nominated genesis even if keepers no longer do.
    /// Walk from a single fresh authority, checking every intervening fence, to the end that the decided
    /// `tombstoned` refusal (`Punctured` or `Lapsed`, as the reader judged it) is then classified at.
    /// Where a segment on the way is gone, that gap answers only for the positions that it reaches.
    async fn classify_active_puncture<T>(
        &self, segment: &SegmentRef, at: Lsn, tombstoned: logkeeper_contract::Refusal,
    ) -> logkeeper_contract::ReadResult<crate::HistoryRead<T>> {
        use crate::segment_continuity::SegmentContinuation;
        use logkeeper_contract::{CheckpointEvidence, Head, Predecessor, Refusal, RootBasis};

        self.verifier.now().replication().refuse_other(segment.members())?;
        if at < segment.genesis.base || !segment.genesis.well_formed_with_replication(self.verifier.now().replication()) {
            return Err(Refusal::Corrupted);
        }
        let head = self.head().await?;
        self.check_head(&head.value)?;
        let end = match head.value {
            Head::Cold(image) => {
                let RootBasis::Checkpoint(cp) = image.basis else { return Err(tombstoned.clone()); };
                if !frame_step::sealed_cut(
                    matches!(&cp.evidence, CheckpointEvidence::Sealed { .. }),
                    cp.genesis() == &segment.genesis.header(), cp.through.0, image.cut.through.0,
                ) {
                    return Err(tombstoned.clone());
                }
                cp.through
            }
            Head::Hot { segment: id, writer, genesis } => {
                if !frame_step::hot_source(id.0, genesis.id().0, writer == genesis.writer, genesis.db.same_database(&self.db)) {
                    return Err(Refusal::Corrupted);
                }
                let mut current = SegmentRef::new(genesis);
                let mut visited = std::collections::HashSet::new();
                loop {
                    if !frame_step::lies_above(current.id == segment.id, current.genesis.base.0, at.0) {
                        return Err(tombstoned.clone());
                    }
                    if !visited.insert(current.id) { return Err(Refusal::Corrupted); }
                    match &current.genesis.predecessor {
                        Predecessor::Segment { id, base, .. } if *id != segment.id => {
                            let dropped = matches!(tombstoned, Refusal::Punctured);
                            let prior = match self.predecessor_evidence(&current).await? {
                                crate::HistoryHolding::Segment { segment, .. } => segment,
                                crate::HistoryHolding::Lost(loss) => return match told(at.0, dropped, Gap::Lost(base.0)) {
                                    Told::Lost => Ok(crate::HistoryRead::Lost(loss)),
                                    Told::Released | Told::Refused => Err(tombstoned),
                                },
                                crate::HistoryHolding::Released(release) => {
                                    let (crate::HistoryRelease::BeforeChain { through }
                                        | crate::HistoryRelease::Trimmed { through }
                                        | crate::HistoryRelease::Dropped { through, .. }) = release;
                                    return match told(at.0, dropped, Gap::Released(through.0)) {
                                        Told::Released => Ok(crate::HistoryRead::Released(release)),
                                        Told::Lost | Told::Refused => Err(tombstoned),
                                    };
                                }
                            };
                            if !prior.consistent() { return Err(Refusal::Corrupted); }
                            current.genesis.continuation_of(&prior.genesis, None, Some(self.verifier.as_ref()))
                                .map_err(|_| Refusal::Corrupted)?;
                            current = prior;
                        }
                        Predecessor::Segment { .. } | Predecessor::Checkpoint(_) => {
                            let fenced = current.genesis.continuation_of(&segment.genesis, None, Some(self.verifier.as_ref()))
                                .map_err(|_| tombstoned.clone())?;
                            break fenced.last;
                        }
                        Predecessor::Empty | Predecessor::Root { .. } => return Err(tombstoned.clone()),
                    }
                }
            }
            Head::End { .. } => return Err(tombstoned.clone()),
        };
        if !frame_step::closed_over(at.0, end.0, segment.genesis.last_allowed.0) { return Err(tombstoned.clone()); }
        self.classify_segment_read_refusal(segment, at, Some(end), tombstoned).await
    }

    /// Keep Logkeeper's committed-prefix verification. Decode only the selected RTDB envelope.
    async fn open_frame_point(&self, segment: &SegmentRef, at: Lsn, end: Option<Lsn>)
        -> std::result::Result<SealedFrame, FrameBatchError>
    {
        if !segment.consistent() || !segment.genesis.db.same_database(&self.db)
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
        let same = commitment_step::page_segment(page.segment.0, segment.id.0);
        match frame_step::page(same, page.from.0, page.committed.0, at.0) {
            frame_step::Page::Holds => Ok(page),
            frame_step::Page::NotYet => Err(FrameBatchError::Keeper(logkeeper_contract::Refusal::Uncommitted { commit: page.committed })),
            frame_step::Page::Foreign => Err(invalid().into()),
        }
    }

    async fn open_frame_batch(&self, segment: &SegmentRef, at: Lsn, end: Option<Lsn>)
        -> std::result::Result<crate::sealed_frame::SealedFrames, FrameBatchError>
    {
        use crate::sealed_frame::SealedFrames;

        if !segment.consistent() || !segment.genesis.db.same_database(&self.db)
            || !segment.genesis.verify_kept_writer_binding(self.verifier.as_ref())
        {
            return Err(invalid().into());
        }

        let page = self.committed_page(segment, at).await?;
        let batch = page.packet(at).ok_or_else(invalid)?.clone();
        let seal = batch.seal();
        if !packet::within_fence(seal.last.0, end.map(|end| end.0)) { return Err(invalid().into()); }
        let count = batch.commits().len();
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
        let witness = WriterSeal { genesis: segment.genesis.clone(), seal: Some(batch.seal()) };
        Ok(SealedFrames::from_validated(witness, openings, &batch, self.verifier.now().replication())?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::{
        lineage::{Birth, FilterDigest, ForkOrigin, ForkPoint, ForkedBirth, LossStart},
    };
    use rtdb_value::{
        coord::{Cut, DatabaseId, TimedCut, Version},
        timestamp::Timestamp,
    };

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
                Err(FrameBatchError::Keeper(logkeeper_contract::Refusal::Busy))));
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

    #[test]
    fn stored_and_opened_frames_fit_their_genesis_and_continuing_overhead_bounds() {
        let point = ForkPoint {
            cut: TimedCut { basis: Cut::new([1; 16], u64::MAX), system_time: Timestamp(i64::MAX) },
            filter: Some(FilterDigest([2; 32])),
        };
        let birth = Birth::Forked(ForkedBirth::new(
            DatabaseId([3; 16]),
            ForkOrigin::SucceedsLoss { lost: DatabaseId([4; 16]), start: LossStart::At(point) }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
        ).unwrap());
        let genesis = FrameHeader::Genesis {
            segment: logkeeper_contract::SegmentId(0), birth, coordinates: FrameCoordinates::aligned(1), digest: [5; 32],
        };
        let mut extension = vec![10, 0x81];
        extension.extend(0_u128.to_be_bytes());
        extension.extend([6; 32]);
        extension.push(0x71);
        extension.extend(1_i64.to_be_bytes());
        extension.extend(1_u64.to_be_bytes());
        extension.extend(1_u32.to_be_bytes());
        extension.extend(1_u64.to_be_bytes());
        extension.extend(1_u64.to_be_bytes());
        extension.extend(1_u32.to_be_bytes());
        extension.push(0x23);
        extension.extend([7; 32]);
        let continuing = FrameHeader::decode(&extension).unwrap();

        assert!(FRAME_OVERHEAD_MAX > CONTINUING_FRAME_OVERHEAD_MAX);
        for (header, expected, max_overhead) in [
            (genesis, FRAME_OVERHEAD_MAX - 24, FRAME_OVERHEAD_MAX),
            (continuing, CONTINUING_FRAME_OVERHEAD_MAX, CONTINUING_FRAME_OVERHEAD_MAX),
        ] {
            let frame = StoredFrame { opening: FrameOpening { header, record_leaf: [8; 32] }, ciphertext: b"payload" };
            let stored = frame.encode().unwrap();
            let opened = frame.reopen(&stored, frame.ciphertext).unwrap();

            assert_eq!(stored.len() - frame.ciphertext.len(), expected - 4);
            assert_eq!(opened.len() - frame.ciphertext.len(), expected);
            assert!(opened.len() - frame.ciphertext.len() <= max_overhead);
            assert_eq!(StoredFrame::decode(&stored).unwrap().opening, frame.opening);
            let (reopened, retained) = StoredFrame::opened(&opened).unwrap();
            assert_eq!(reopened.opening, frame.opening);
            assert_eq!(retained, stored.len() as u64);
            assert!(StoredFrame::opened(&stored).is_err());
            assert!(StoredFrame::decode(&opened).is_err());
            assert_eq!(frame.encode_pair(frame.ciphertext).unwrap(), (stored.clone(), opened));

            let (sealed, accepted) = frame.encode_pair(b"clear").unwrap();
            assert_eq!(sealed, stored);
            let (read, charge) = StoredFrame::opened(&accepted).unwrap();
            assert_eq!(read.opening, frame.opening);
            assert_eq!(read.ciphertext, b"clear");
            assert_eq!(charge, sealed.len() as u64);
            assert_ne!(charge, accepted.len() as u64);
            assert!(StoredFrame::opened(&accepted[..19]).is_err());
            let mut short = stored.to_vec();
            short[12..16].copy_from_slice(&u32::MAX.to_be_bytes());
            assert!(StoredFrame::decode(&short).is_err());
            assert_eq!(accepted, frame.reopen(&sealed, b"clear").unwrap());
            let mut foreign = sealed.to_vec();
            foreign[16] ^= 1;
            assert!(frame.reopen(&foreign, b"clear").is_err());
            assert!(frame.reopen(&accepted, b"clear").is_err());
            assert!(frame.reopen(&short, b"clear").is_err());
            for size in [0, 1, 2, u32::MAX as usize] {
                let opened = frame.encode_as(&charge::prefix(size).unwrap()).unwrap();
                let (reopened, retained) = StoredFrame::opened(&opened).unwrap();
                assert_eq!(reopened.opening, frame.opening);
                assert_eq!(retained, size.max(1) as u64);
                assert!(StoredFrame::opened(&opened[..15]).is_err());
                assert!(StoredFrame::opened(&opened[..16]).is_err());
                let mut wrong = opened.to_vec();
                wrong[11] ^= 1;
                assert!(StoredFrame::opened(&wrong).is_err());
            }
            if let Some(too_large) = (u32::MAX as usize).checked_add(1) {
                assert!(charge::prefix(too_large).is_none());
            }
        }
    }
}

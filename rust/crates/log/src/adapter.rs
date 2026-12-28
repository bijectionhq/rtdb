//! Passive access to one installed writer.
//!
//! The handle borrows the writer and its evidence readers.
//! It owns no queue, clock, lease, retry loop or recovery state.
//! The caller keeps a claim before awaiting a submission and can settle it after replacing the writer.
//! A cursor denotes the next frame, including controls that leave the database version unchanged.

use std::sync::Arc;

use logkeeper_contract::{BatchSeal, Checkpoint, EvidenceVerifier, Lsn, Record, SegmentId, root_digest};
use logkeeper_proto::{
    AppendExpectation, AppendSettlement, Cause, HeadReads, Pending, SegmentReads, SegmentRef,
    VerifiedAppendError, WriteFailure, Writer,
};
use rtdb_frame_evidence::frame_header::FrameOpening;
use rtdb_storage_encoding::coord::{Cut, DatabaseId};
use rtdb_value::error::Anomaly;

use crate::{DatabaseLog, log_anomaly, segment_log::{SealedRecord, commitment::StoredFrame}, write_anomaly};

mod proof;
pub use proof::CommitProof;

/// An opaque next-frame token scoped to one database and segment.
/// A roll starts a new stream at the new writer's opening.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct LogCursor {
    database: DatabaseId,
    segment: SegmentId,
    next: Lsn,
}

impl LogCursor {
    pub fn database(self) -> DatabaseId { self.database }

    pub(crate) fn segment_id(self) -> SegmentId { self.segment }

    fn first(segment: &SegmentRef) -> Self {
        Self {
            database: DatabaseId::from_log_number(segment.log_ref().log.0),
            segment: segment.id,
            next: segment.genesis.base,
        }
    }
}

impl crate::seat::Stand {
    /// Pin the current segment before the first recovery operation.
    pub fn cursor(&self) -> LogCursor { LogCursor::first(&self.segment) }
}

/// The verified, public part of a single committed frame.
/// The digest is the hiding digest from the signed header.
pub struct CommitStreamItem {
    pub cut: Cut,
    pub digest: [u8; 32],
    pub next: LogCursor,
    pub proof: CommitProof,
}

/// A checkpoint binding the image digest to a verified batch end.
/// This proves the log boundary. The owner of the image still has to publish it.
pub struct DurableRoot(Checkpoint);

impl DurableRoot {
    pub fn matches(&self, image: &[u8]) -> bool {
        self.0.opaque_root_digest == root_digest(image)
    }
}

/// Evidence of conflicting histories, for the incident recorder.
/// The writer uses the predecessor bound before releasing the held evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitConflict {
    held: Option<Box<BatchSeal>>,
    sent: Box<BatchSeal>,
}

impl CommitConflict {
    pub(crate) fn new(held: Option<Box<BatchSeal>>, sent: Box<BatchSeal>) -> Self { Self { held, sent } }

    pub fn predecessor_end(&self) -> u64 { self.sent.previous_last.0 }

    pub fn held_bytes(&self) -> Option<Vec<u8>> { self.held.as_deref().map(Self::bytes) }

    pub fn sent_bytes(&self) -> Vec<u8> { Self::bytes(&self.sent) }

    fn bytes(seal: &BatchSeal) -> Vec<u8> {
        let mut bytes = Vec::new();
        seal.put(&mut bytes);
        bytes
    }
}

/// A definite refusal. Only backpressure permits waiting for room on this submission.
#[derive(Debug)]
pub enum StorageRefusal {
    Busy,
    Superseded(Anomaly),
    WrongStream,
    InvalidFrame,
    Unproven,
    Storage(Anomaly),
}

impl StorageRefusal {
    pub fn anomaly(self) -> Anomaly {
        match self {
            Self::Busy => log_anomaly(Cause::Busy),
            Self::Superseded(error) => error,
            Self::WrongStream => log_anomaly(Cause::InvalidBasis),
            Self::InvalidFrame => log_anomaly(Cause::Corrupted),
            Self::Unproven => log_anomaly(Cause::Unreachable),
            Self::Storage(error) => error,
        }
    }

    fn from_cause(cause: Cause) -> Self {
        match cause {
            Cause::Busy => Self::Busy,
            Cause::Fenced | Cause::HeadMoved { .. } => Self::Superseded(log_anomaly(cause)),
            cause => Self::Storage(log_anomaly(cause)),
        }
    }
}

/// A nonempty packet's identity, fixed before the writer replies.
/// The claim holds no record bodies.
#[derive(Clone)]
pub struct Claim {
    origin: SegmentRef,
    expected: AppendExpectation,
}

impl Claim {
    /// Position for a pipelined successor. This grant of order says nothing about commitment.
    pub fn following(&self) -> Option<LogCursor> {
        Some(LogCursor {
            database: DatabaseId::from_log_number(self.origin.log_ref().log.0),
            segment: self.origin.id,
            next: self.expected.last().next()?,
        })
    }
}

/// A loss declaration supersedes packet settlement and gives no admission verdict.
pub enum Settlement {
    Admitted,
    Excluded,
    Undecided,
    DeclaredLoss,
}

/// An acknowledgement verified by Logkeeper against this submission.
pub struct VerifiedAppend(logkeeper_proto::VerifiedAppend);

impl VerifiedAppend {
    pub fn next(&self) -> Option<LogCursor> {
        Some(LogCursor {
            database: DatabaseId::from_log_number(self.0.log_ref().log.0),
            segment: self.0.segment(),
            next: self.0.end().next()?,
        })
    }

    /// The private restore fence must close the exact acknowledged packet.
    pub fn closes(&self, fence: &crate::RestoreFence<'_>) -> bool {
        let (end, chain) = fence.recovered();
        fence.segment().genesis.header() == *self.0.header() && end == self.0.end() && chain == self.0.chain()
    }
}

#[derive(Debug)]
pub enum RollReason {
    Expired,
    Cutoff(Anomaly),
    RejectedPacket,
}

impl RollReason {
    pub fn anomaly(self) -> Anomaly {
        log_anomaly(match self {
            Self::Expired => Cause::Expired,
            Self::Cutoff(error) => return error,
            Self::RejectedPacket => Cause::Busy,
        })
    }
}

/// Only a verified acknowledgement advances the logical writer.
/// An unknown outcome preserves the exact claim, including after a malformed acknowledgement.
#[must_use]
pub enum AppendOutcome {
    Committed(VerifiedAppend),
    Refused(StorageRefusal),
    Unknown(Claim, Anomaly),
    NeedsRoll(RollReason),
}

/// A single submission to Logkeeper's ordered pipeline.
/// Dropping the future does not withdraw the append.
#[must_use]
pub struct PendingCommit {
    claim: Claim,
    pending: Result<Pending, Anomaly>,
    verifier: Arc<dyn EvidenceVerifier>,
}

impl PendingCommit {
    #[cfg(feature = "test-fixtures")]
    pub fn refused_for_test(log: &DatabaseLog, writer: &dyn Writer, expected: AppendExpectation, error: WriteFailure) -> Self {
        let pending = Pending::new(expected, logkeeper_proto::LeaseStart::none(), Box::pin(async move { Err(error) }));
        Self {
            claim: Claim { origin: writer.segment().clone(), expected },
            pending: Ok(pending),
            verifier: Arc::clone(&log.verifier),
        }
    }

    pub fn claim(&self) -> &Claim { &self.claim }

    pub async fn resolve(self) -> AppendOutcome {
        let Self { claim, pending, verifier } = self;
        let pending = match pending {
            Ok(pending) => pending,
            Err(error) => return AppendOutcome::Unknown(claim, error),
        };
        match pending.resolve_verified(&claim.origin, &claim.expected, verifier.as_ref()).await {
            Ok(verified) => AppendOutcome::Committed(VerifiedAppend(verified)),
            Err(VerifiedAppendError::Write(error)) => failure(claim, error),
            Err(VerifiedAppendError::ExpectationMismatch | VerifiedAppendError::InvalidAck(_)) => {
                AppendOutcome::Unknown(claim, StorageRefusal::InvalidFrame.anomaly())
            }
        }
    }
}

fn failure(claim: Claim, error: WriteFailure) -> AppendOutcome {
    match error {
        WriteFailure::Unknown(_) | WriteFailure::Definite(Cause::Equivocated { .. }) =>
            AppendOutcome::Unknown(claim, write_anomaly(error)),
        WriteFailure::Definite(Cause::Expired) => AppendOutcome::NeedsRoll(RollReason::Expired),
        WriteFailure::Definite(cause @ Cause::PastEnd { end: None, .. }) => AppendOutcome::NeedsRoll(RollReason::Cutoff(log_anomaly(cause))),
        WriteFailure::Definite(Cause::Busy) => AppendOutcome::NeedsRoll(RollReason::RejectedPacket),
        WriteFailure::Definite(cause) => AppendOutcome::Refused(StorageRefusal::from_cause(cause)),
    }
}

/// The writer took no packet. A full pipeline allows retrying on the same writer.
#[derive(Debug)]
pub enum NotSubmitted {
    Refused(StorageRefusal),
    NeedsRoll(RollReason),
}

impl NotSubmitted {
    pub fn anomaly(self) -> Anomaly {
        match self {
            Self::Refused(cause) => cause.anomaly(),
            Self::NeedsRoll(reason) => reason.anomaly(),
        }
    }
}

/// Prepared frames for one send. Retain the batch for a retry only if submission returned Busy.
pub struct AppendBatch {
    cursor: LogCursor,
    records: Vec<Record>,
    expected: AppendExpectation,
}

impl AppendBatch {
    fn new(cursor: LogCursor, records: Vec<Record>) -> Result<Self, StorageRefusal> {
        if records.is_empty() { return Err(StorageRefusal::InvalidFrame); }
        let expected = AppendExpectation::for_records(cursor.segment, cursor.next, &records)
            .ok_or(StorageRefusal::InvalidFrame)?;
        Ok(Self { cursor, records, expected })
    }

    pub fn sealed(cursor: LogCursor, record: SealedRecord) -> Result<Self, StorageRefusal> {
        if !record.for_segment(cursor.segment) { return Err(StorageRefusal::WrongStream); }
        Self::new(cursor, vec![record.into_record()])
    }
}

/// A caller-owned writer with the same contract for hosted and local logs.
/// Submission claims immediately. Keep the claim if the wait is cancellable.
/// Pull verifies the original signed opening and the writer's commit covering it.
#[async_trait::async_trait]
pub trait RtdbLog: Send + Sync {
    fn start(&self) -> LogCursor;
    fn submit(&self, batch: &AppendBatch) -> Result<PendingCommit, NotSubmitted>;
    async fn ready(&self);
    async fn settle(&self, claim: &Claim) -> Result<Settlement, StorageRefusal>;
    async fn pull(&self, cursor: LogCursor) -> Result<CommitStreamItem, StorageRefusal>;
    fn verify(&self, cursor: LogCursor, proof: CommitProof) -> Result<CommitStreamItem, StorageRefusal>;
    fn checkpoint(&self, through: &VerifiedAppend, image: &[u8]) -> Result<DurableRoot, StorageRefusal>;
}

type Decode = fn(SegmentId, Lsn, &Record) -> Option<FrameOpening>;

/// A borrowed view of the physical roles installed together by the host.
pub struct WriterPort<'a> {
    writer: &'a dyn Writer,
    verifier: &'a Arc<dyn EvidenceVerifier>,
    heads: &'a dyn HeadReads,
    segments: &'a dyn SegmentReads,
    decode: Decode,
}

impl DatabaseLog {
    /// Borrow the writer of a private restore after reserving the working head.
    pub fn restore_port<'a>(&'a self, writer: &'a dyn Writer) -> Result<WriterPort<'a>, StorageRefusal> {
        if writer.segment().log_ref() != &self.log_ref() { return Err(StorageRefusal::WrongStream); }
        Ok(WriterPort {
            writer, verifier: &self.verifier, heads: self.head_reads().as_ref(), segments: self.segments().as_ref(),
            decode: |_, _, record| StoredFrame::decode(&record.bytes).ok().map(|frame| frame.opening),
        })
    }
}

impl<'a> WriterPort<'a> {
    /// Bind the embedded writer and its local record decoder at the storage boundary.
    #[cfg(feature = "local")]
    pub fn local(
        writer: &'a dyn Writer, verifier: &'a Arc<dyn EvidenceVerifier>, heads: &'a dyn HeadReads,
        segments: &'a dyn SegmentReads, decode: Decode,
    ) -> Result<Self, StorageRefusal> {
        if !rtdb_frame_evidence::frame_header::is_local_cell(&writer.segment().log_ref().cluster) {
            return Err(StorageRefusal::WrongStream);
        }
        Ok(Self { writer, verifier, heads, segments, decode })
    }

    #[cfg(feature = "local")]
    pub fn local_batch(
        &self, expected: &AppendExpectation, records: Vec<Record>,
    ) -> Result<AppendBatch, StorageRefusal> {
        let batch = AppendBatch::new(LogCursor { next: expected.at(), ..self.start() }, records)?;
        if batch.expected != *expected { return Err(StorageRefusal::InvalidFrame); }
        Ok(batch)
    }

    fn check(&self, cursor: LogCursor) -> Result<(), StorageRefusal> {
        let first = self.start();
        if first.database != cursor.database || first.segment != cursor.segment || cursor.next < first.next {
            return Err(StorageRefusal::WrongStream);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl RtdbLog for WriterPort<'_> {
    fn start(&self) -> LogCursor { LogCursor::first(self.writer.segment()) }

    fn submit(&self, batch: &AppendBatch) -> Result<PendingCommit, NotSubmitted> {
        self.check(batch.cursor).map_err(NotSubmitted::Refused)?;
        let mut claim = Claim { origin: self.writer.segment().clone(), expected: batch.expected };
        let pending = match self.writer.send(batch.cursor.next, batch.records.clone()) {
            Ok(pending) => match claim.expected.refine(&pending.expectation()) {
                Some(bound) => {
                    claim.expected = bound;
                    Ok(pending)
                }
                None => Err(StorageRefusal::InvalidFrame.anomaly()),
            },
            Err(WriteFailure::Definite(Cause::Expired)) => return Err(NotSubmitted::NeedsRoll(RollReason::Expired)),
            Err(WriteFailure::Definite(cause @ Cause::PastEnd { end: None, .. })) => return Err(NotSubmitted::NeedsRoll(RollReason::Cutoff(log_anomaly(cause)))),
            Err(error @ (WriteFailure::Unknown(_) | WriteFailure::Definite(Cause::Equivocated { .. }))) =>
                Err(write_anomaly(error)),
            Err(WriteFailure::Definite(cause)) => return Err(NotSubmitted::Refused(StorageRefusal::from_cause(cause))),
        };
        Ok(PendingCommit { claim, pending, verifier: Arc::clone(self.verifier) })
    }

    async fn ready(&self) { self.writer.ready().await; }

    async fn settle(&self, claim: &Claim) -> Result<Settlement, StorageRefusal> {
        if !claim.origin.log_ref().same_log(self.writer.segment().log_ref()) {
            return Err(StorageRefusal::WrongStream);
        }
        let settled = claim.expected.settle(self.heads, self.segments, &claim.origin, self.verifier.as_ref())
            .await.map_err(StorageRefusal::from_cause)?;
        Ok(match settled {
            AppendSettlement::Admitted(_) => Settlement::Admitted,
            AppendSettlement::Excluded { .. } => Settlement::Excluded,
            AppendSettlement::Undecided => Settlement::Undecided,
            AppendSettlement::Lost(_) => Settlement::DeclaredLoss,
        })
    }

    async fn pull(&self, cursor: LogCursor) -> Result<CommitStreamItem, StorageRefusal> {
        self.check(cursor)?;
        let segment = self.writer.segment();
        let at = cursor.next;
        let page = self.segments.read(segment, at, 1).await.map_err(StorageRefusal::from_cause)?;
        page.opening().advance(segment.id, at, &page).map_err(|_| StorageRefusal::InvalidFrame)?;
        let [(found, record)] = page.records.as_slice() else { return Err(StorageRefusal::Unproven) };
        if *found != at || page.committed < at { return Err(StorageRefusal::Unproven); }
        let batch = page.packet(at).ok_or(StorageRefusal::InvalidFrame)?;
        let opening = (self.decode)(segment.id, at, record).ok_or(StorageRefusal::InvalidFrame)?;
        if opening.commitment().ok() != Some(record.plain_commit) || batch.commit(at) != Some(record.plain_commit) {
            return Err(StorageRefusal::InvalidFrame);
        }
        let seal = self.writer.committed_seal_holding(at).map_err(StorageRefusal::from_cause)?;
        if seal.chain != batch.seal().chain || seal.last != batch.seal().last {
            return Err(StorageRefusal::InvalidFrame);
        }
        let path = batch.path(at).ok_or(StorageRefusal::InvalidFrame)?;
        let proof = CommitProof::encode(segment, seal, opening, path, self.verifier.now().replication())?;
        self.verify(cursor, proof)
    }

    fn verify(&self, cursor: LogCursor, proof: CommitProof) -> Result<CommitStreamItem, StorageRefusal> {
        self.check(cursor)?;
        proof.open(self.writer.segment(), cursor, self.verifier.as_ref())
    }

    fn checkpoint(&self, through: &VerifiedAppend, image: &[u8]) -> Result<DurableRoot, StorageRefusal> {
        if through.0.header() != &self.writer.segment().genesis.header() { return Err(StorageRefusal::WrongStream); }
        let digest = root_digest(image);
        let checkpoint = self.writer.checkpoint(through.0.end(), digest).map_err(StorageRefusal::from_cause)?;
        if checkpoint.genesis() != through.0.header() || checkpoint.through != through.0.end()
            || checkpoint.chain != through.0.chain() || checkpoint.opaque_root_digest != digest
            || checkpoint.verify_evidence(self.verifier.as_ref()).is_err()
        {
            return Err(StorageRefusal::InvalidFrame);
        }
        Ok(DurableRoot(checkpoint))
    }
}

//! The database's log: the segments of its log a writer's seat names (SPEC r4 §2).
//! Authority over the log is the segment the writer's own head CAS installed; a seal fences the segment's appends and
//! drops, so nothing here checks it again.
//! Records go to the log as plaintext: the log client seals each under its segment's key (IDEAL §0.1).

use std::sync::Arc;

use std::{fmt, future::Future};

use bytes::Bytes;
use futures::{StreamExt, stream::FuturesOrdered};
use logkeeper_contract::{
    BatchSeal, Fresh, Lsn, Record as KeeperRecord, Refusal, SegmentRef, Stamps, Unknown, UnknownCause,
    WriteError, WriteResult,
};
use rtdb_history::frame_header::{
    ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment,
    HeaderInput, RestoredRecordOpening,
};
use rtdb_value::{coord::WriterEpoch, error::{Anomaly, AnomalyCategory, FaultKind, Kind, Result}};
use uuid::Uuid;

use crate::append_capacity::AppendKind;

/// Wakes a waiter when its database applies a new log position, or when the log holds an entry the database has not applied, such as one another writer appended.
/// It never holds the database, so the waiter reads afresh after each wake.
#[derive(Clone)]
pub struct AppliedWatch {
    applied: tokio::sync::watch::Receiver<Lsn>,
    db_log: SegmentLog,
}

impl AppliedWatch {
    pub fn position(&self) -> Lsn { *self.applied.borrow() }

    /// Marks the database's current applied position seen.
    pub fn mark_seen(&mut self) {
        let _ = self.applied.borrow_and_update();
    }

    /// Returns at `until`, or once the database applies a position not marked seen, or once the log holds an entry past the database's applied position.
    pub async fn changed(&mut self, until: tokio::time::Instant) -> Result<()> {
        let applied = *self.applied.borrow();
        tokio::select! {
            changed = self.applied.changed() => changed.map_err(|_| Anomaly::from_code(crate::errors::DATABASE_CLOSED, "The database closed")),
            held = self.db_log.wait_after(applied, until), if self.db_log.seat().is_some() => held,
            _ = tokio::time::sleep_until(until) => Ok(()),
        }
    }

    /// Waits until this database applies a local log position not yet marked seen,
    /// without starting a log long poll.
    pub async fn local_changed(&mut self) -> Result<()> {
        self.applied.changed().await.map_err(|_| Anomaly::from_code(crate::errors::DATABASE_CLOSED, "The database closed"))
    }

    /// Waits until this database's applied position reaches at least `target`.
    pub async fn wait_local_at_least(&mut self, target: Lsn) -> Result<()> {
        self.applied
            .wait_for(|&applied| applied >= target)
            .await
            .map(|_| ())
            .map_err(|_| Anomaly::from_code(crate::errors::DATABASE_CLOSED, "The database closed"))
    }
}

pub type SegmentLogResult<T> = std::result::Result<T, SegmentLogError>;

/// A committed slice of a database's history.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Page {
    /// The first position the history still holds.
    floor: Lsn,
    /// The highest position the read's quorum evidenced as committed: a later read can report a lower one.
    head: Lsn,
    records: Vec<(Lsn, Bytes)>,
}

impl Page {
    /// A page whose commit evidence ends below `at` certifies nothing: another quorum, or a keeper restarted since,
    /// can report less than the evidence `at` was applied on (Logkeeper K7), so it is no regression of the log.
    fn unchanged_tail(mut self, at: Lsn, floor: Lsn) -> Option<Bytes> {
        if self.head != at || self.floor != floor || self.records.len() != 1 {
            return None;
        }
        self.records.pop().filter(|(position, _)| *position == at).map(|(_, bytes)| bytes)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtensionKind {
    Frame,
    Record,
}

impl ExtensionKind {
    pub fn from_anomaly(error: &Anomaly) -> Option<Self> {
        if error.code == rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED {
            Some(Self::Frame)
        } else if error.code == rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED {
            Some(Self::Record)
        } else {
            None
        }
    }

    pub fn anomaly(self) -> Anomaly {
        match self {
            Self::Frame => rtdb_history::frame_header::extension_unsupported(),
            Self::Record => rtdb_format::log_record::extension_unsupported(),
        }
    }

    fn from_opening_error(error: Anomaly, at: Lsn) -> SegmentLogError {
        match Self::from_anomaly(&error) {
            Some(kind) => SegmentLogError::Extension { at, kind },
            None => SegmentLogError::Corrupted,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentLogError {
    /// A successor writes the history.
    Fenced,
    /// Definite: the segment reached its lifetime and nothing of the batch was appended. The writer rolls onto a fresh
    /// segment before it appends again, and is never withdrawn.
    Expired,
    /// No keeper accepted the proposed ceiling.
    WallAhead { wall_us: i64 },
    Conflict { head: Lsn },
    /// Below what the log retains: the first readable position is `base`.
    Trimmed { base: Lsn },
    TooLarge { max: usize },
    Full,
    /// A definite cutoff refusal. A seal includes the recovered end.
    PastEnd { last_allowed: Lsn, end: Option<Lsn> },
    /// Definite: nothing was accepted.
    Unauthorized,
    /// The caller's authenticated scope does not admit the requested log operation.
    NotInScope,
    StorageDenied { operation: logkeeper_contract::ObjectOperation, object: String },
    NotFound,
    Ended { size: Lsn, split: bool },
    /// A mutation may have taken effect.
    Unavailable,
    /// The keeper definitely refused the request as malformed.
    Malformed,
    /// The head CAS judge refused publication before writing.
    JudgeRefused { code: String, detail: String },
    /// A sealed frame requires the selected stream interpreter.
    Extension { at: Lsn, kind: ExtensionKind },
    /// Served data failed verification.
    Corrupted,
    /// Never retried: a keeper answered an append whose seal equivocates with one of this writer's key it holds, so a
    /// writer bug or another process signing with the segment's key signed one of them.
    /// `held` is the keeper's seal, where it verified, and `sent` the writer's. Whether the batch landed is unknown either
    /// way: Logkeeper's definite form stored nothing of the append, but its positions may hold the other signer's records.
    Equivocated { held: Option<BatchSeal>, sent: BatchSeal },
}

/// The log drop or the publication that must precede it failed.
pub enum DropCoveredError {
    Log(SegmentLogError),
    Evidence(Anomaly),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropDisposition {
    Dropped,
    StillNeeded,
    Pending,
}

impl fmt::Display for SegmentLogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, formatter)
    }
}

impl std::error::Error for SegmentLogError {}

const PAGE_SIZE: usize = 128;
/// The most records and bytes one `append` carries.
const APPEND_RECORDS: usize = 4096;
const APPEND_BYTES: usize = 4 * 1024 * 1024;
pub mod commitment;
mod record_frame;
pub mod replay_order;
mod retained;
pub use retained::{Retained, RetainedEnd};
mod scan;
pub use scan::{FindTxError, Records, ScanError};
use record_frame::{COMPRESSED_RECORD_HEADER, Frame, MAX_DECODED_RECORD_BYTES};

pub fn retained_charge(payload_len: usize) -> u64 {
    payload_len.max(1) as u64
}

#[derive(Clone)]
pub struct SegmentLog {
    pub database: Uuid,
    tail: Arc<TailPoll>,
    /// The segment this database writes, once it observed its own head CAS install it (SPEC r4 §2.3).
    seat: Option<SeatedLog>,
    protection: Option<Arc<dyn commitment::RecordProtection>>,
    frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
    record_facts: &'static dyn rtdb_format::log_record::RecordFacts,
    fork_birth: Option<(rtdb_history::lineage::ForkedBirth, Option<Bytes>)>,
    replication: logkeeper_contract::Replication,
}

/// A writer's seat: its capability, whose stand names the only segment its appends go to and the fenced segments
/// before it that hold the records above the root it opened from.
#[derive(Clone)]
pub struct SeatedLog {
    pub log: crate::DatabaseLog,
    pub writer: Arc<crate::seat::Seat>,
    /// The writer's entries carry it; a fenced segment reads as a successor's promise above it.
    pub epoch: WriterEpoch,
    /// Takes each append's witnessed interval, and gives it to the next entry this writer seals.
    pub witnessed: Arc<crate::WitnessedTime>,
}

impl SeatedLog {
    /// The segment this writer alone appends to.
    pub fn segment(&self) -> SegmentRef { self.writer.segment() }

    /// Its segment and the tail below it, as one value.
    pub fn stand(&self) -> Arc<crate::seat::Stand> { self.writer.stand() }

    /// Whether this writer holds its head lease against the cell's quiet window and actual `ClockBounds::max_rate_ppm`
    /// ([`crate::seat::Seat::has_head_lease_with_rate`]).
    pub fn has_head_lease(&self) -> bool {
        self.writer.has_head_lease_with_rate(self.log.limits.quiet(), self.log.clock_bounds().max_rate_ppm)
    }

    /// The epoch a scope check of this writer is judged at, and whether this writer still owns the head. Under the head
    /// lease no successor can have fenced, so it is this writer's epoch with no Logkeeper round. Otherwise the head is
    /// read with the stand fixed ([`crate::seat::Seat::observe_head`]): an in-place segment roll advances the register
    /// version while retaining the writer's epoch, and a successor's head answers the epoch recorded there. The one owner
    /// of this choice for every scope check: the caller still refuses a head it does not own or a stand seen fenced.
    pub async fn head_epoch(&self) -> logkeeper_contract::ReadResult<(u64, bool)> {
        if self.has_head_lease() { return Ok((self.epoch.0, true)) }
        let (recorded, owns_head) = self.writer.observe_head_at(&self.log, self.epoch.0).await?;
        Ok((if owns_head { self.epoch.0 } else { recorded }, owns_head))
    }

    /// Whether `observed` names this seated writer's exact active segment and tenure.
    pub fn matches_observed(&self, observed: &crate::scoped_head::HeadObservation) -> bool {
        self.writer.matches_observed_head(observed, self.epoch.0, self.log.scoped_heads.is_some())
    }

    /// Whether `observed` names a segment owned by this seated writer's tenure (including in-place rolls).
    pub fn owns_observed(&self, observed: &crate::scoped_head::HeadObservation) -> bool {
        self.writer.owns_observed_head(observed, self.epoch.0, self.log.scoped_heads.is_some())
    }
}

/// A fresh round's answer to a seated database (SPEC §5).
#[derive(Clone, Copy, Debug)]
pub enum FreshHead {
    /// The round answered on the seat's own segment: `head` is its committed target.
    Held { head: Lsn, last_masking: Lsn, epoch: WriterEpoch },
    /// The head names another segment, or is parked or ended: a successor fenced the seat's segment.
    Fenced,
    /// The round answered on the seat's own segment with records above its commit: the tail is still moving, so the
    /// round names no head. A plain reader answers it as `Unavailable` ([`Self::committed`]).
    Uncommitted,
}

impl FreshHead {
    /// This answer, or `Unavailable` while the tail is moving: what a reader that needs a head makes of it.
    pub fn committed(self) -> SegmentLogResult<Self> {
        match self {
            Self::Uncommitted => Err(SegmentLogError::Unavailable),
            held_or_fenced => Ok(held_or_fenced),
        }
    }

    /// The head, while this database writes the head's segment at `epoch`; `Unavailable` while the tail is moving.
    pub fn held_at(self, epoch: WriterEpoch) -> SegmentLogResult<Option<Lsn>> {
        match self {
            Self::Held { head, epoch: held, .. } if held == epoch => Ok(Some(head)),
            Self::Held { .. } | Self::Fenced => Ok(None),
            Self::Uncommitted => Err(SegmentLogError::Unavailable),
        }
    }
}

/// The first pause of a caught-up tail poll before it reads the log again.
const TAIL_POLL_FIRST_BACKOFF: std::time::Duration = std::time::Duration::from_millis(5);
/// The longest pause between two reads of a caught-up tail poll.
const TAIL_POLL_MAX_BACKOFF: std::time::Duration = std::time::Duration::from_millis(250);

/// One log long poll shared by every waiter of a database log: the first waiter
/// polls, the others wait for what it finds, and one of them takes over when
/// it ends without news.
#[derive(Default)]
struct TailPoll {
    polling: tokio::sync::Mutex<()>,
    /// A position the last poll found committed, published to the waiters.
    found: tokio::sync::watch::Sender<u64>,
    ended: tokio::sync::Notify,
}

/// The running poll. Ending it, including by dropping its waiter, frees the
/// poll before waking the waiters, so a woken waiter can take it over.
struct Polling<'a> {
    guard: Option<tokio::sync::MutexGuard<'a, ()>>,
    ended: &'a tokio::sync::Notify,
}

impl Drop for Polling<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        self.ended.notify_waiters();
    }
}

/// Reads the committed position until it passes `applied` or `until` passes, publishing each read to `found`.
/// Between reads of a caught-up log it pauses with bounded exponential backoff.
async fn poll_committed<F>(
    found: &tokio::sync::watch::Sender<u64>, applied: Lsn, until: tokio::time::Instant, mut read: impl FnMut() -> F,
) -> Result<()>
where
    F: Future<Output = Result<Lsn>>,
{
    let mut backoff = TAIL_POLL_FIRST_BACKOFF;
    loop {
        let committed = read().await?;
        found.send_replace(committed.0);
        let now = tokio::time::Instant::now();
        if committed > applied || now >= until {
            return Ok(());
        }
        tokio::time::sleep_until(until.min(now + backoff)).await;
        backoff = (backoff * 2).min(TAIL_POLL_MAX_BACKOFF);
    }
}

/// One framed log entry carrying its decoded record.
pub struct Entry<R> {
    pub epoch: WriterEpoch,
    pub record: R,
    pub fork: Option<rtdb_history::lineage::ForkGenesis>,
    pub sections: rtdb_history::Entry,
    /// The interval the keepers witnessed at an earlier append, folded into this entry's signed header: read on
    /// decode, and set on encode to what the seat folded.
    pub witnessed: Vec<crate::FoldedWitness>,
    /// Where the frame sits on the version line, which its signed header carries: read on decode, and set on encode
    /// from the writer's stream map (SHARD-v1 §11 F2).
    pub coordinates: rtdb_history::frame_header::FrameCoordinates,
}

impl<R> Entry<R> {
}

/// A fresh checked keeper round for one database's idle Beacon, carrying its
/// verified X-7 online true-time bounds.
pub struct IdleTimeSample {
    database: uuid::Uuid,
    stamps: Stamps,
    online: logkeeper_contract::OnlineBounds,
}

impl IdleTimeSample {
    pub fn lower(&self) -> rtdb_value::timestamp::Timestamp {
        rtdb_value::timestamp::Timestamp(self.online.earliest_end_us())
    }

    pub fn lower_bound(&self) -> logkeeper_contract::SafeLowerBound {
        self.online.lower_bound()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct PreparedFrame {
    pub record: KeeperRecord,
    pub accepted: Bytes,
    pub digest: [u8; 32],
    pub witnessed: Vec<crate::FoldedWitness>,
    pub restore_opening: Option<rtdb_history::frame_header::RestoredRecordOpening>,
}

/// The seat inputs for one frame, frozen before encoding leaves the writer.
pub struct CapturedFrame {
    log: Arc<SegmentLog>,
    stand: Arc<crate::seat::Stand>,
    at: Lsn,
    coordinates: FrameCoordinates,
    witnessed: Vec<crate::FoldedWitness>,
}

impl CapturedFrame {
    pub fn log(&self) -> &SegmentLog { &self.log }
    pub fn at(&self) -> Lsn { self.at }
    pub fn coordinates(&self) -> FrameCoordinates { self.coordinates }

    pub async fn seal(
        self, epoch: WriterEpoch, record: &[u8], masking: bool, header: HeaderInput<'_>,
    ) -> Result<PreparedFrame> {
        let plain = PreparedPlain::new(epoch, record, self.witnessed)?;
        self.log.seal_plain(&self.stand, self.at, self.coordinates, plain, masking, header).await
    }
}

/// Framed plaintext and the witnesses that the accepted record must retain.
pub struct PreparedPlain {
    bytes: Vec<u8>,
    witnessed: Vec<crate::FoldedWitness>,
}

impl PreparedPlain {
    fn new(epoch: WriterEpoch, record: &[u8], witnessed: Vec<crate::FoldedWitness>) -> Result<Self> {
        let record = pack_record(record)?;
        let bytes = encode_entry(epoch.0, &witnessed, &record)?;
        Ok(Self { bytes, witnessed })
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Builds both representations from one opening and charges replay for the stored size.
    pub fn finish_frame(
        self, opening: FrameOpening, ciphertext: Bytes, restore_opening: Option<RestoredRecordOpening>, masking: bool,
    ) -> Result<PreparedFrame> {
        if opening.header.idle_witness().is_some() && !self.witnessed.is_empty() {
            return Err(invalid_entry());
        }
        let commit = opening.commitment()?;
        let digest = opening.header.digest();
        let mut witnessed = self.witnessed;
        witnessed.extend(idle_intervals(&opening.header));
        let sealed = commitment::StoredFrame { opening: opening.clone(), ciphertext: &ciphertext }.encode()?;
        let accepted = commitment::StoredFrame { opening, ciphertext: &self.bytes }.encode_opened(sealed.len())?;
        let record = if masking { KeeperRecord::masking(sealed, commit) } else { KeeperRecord::plain(sealed, commit) };
        Ok(PreparedFrame { record, accepted, digest, witnessed, restore_opening })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Framed {
    pub epoch: WriterEpoch,
    pub witnessed: Vec<crate::FoldedWitness>,
    pub record: Vec<u8>,
}

impl SegmentLog {
    pub fn new(database: Uuid) -> Self {
        Self { database, tail: Arc::default(), seat: None, protection: None,
            frame_facts: &rtdb_history::frame_facts::AlignedFacts,
            record_facts: &rtdb_format::log_record::AlignedRecordFacts, fork_birth: None,
            replication: logkeeper_contract::Replication::Standard }
    }

    pub fn with_replication(self, replication: logkeeper_contract::Replication) -> Self {
        Self { replication, ..self }
    }

    pub fn with_frame_facts(self, frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts) -> Self {
        Self { frame_facts, ..self }
    }

    pub fn facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts {
        self.seat.as_ref().and_then(|seat| seat.log.scoped_heads.as_ref())
            .map_or(self.frame_facts, |registers| registers.facts)
    }

    pub fn with_record_facts(self, record_facts: &'static dyn rtdb_format::log_record::RecordFacts) -> Self {
        Self { record_facts, ..self }
    }

    pub fn record_facts(&self) -> &'static dyn rtdb_format::log_record::RecordFacts { self.record_facts }


    pub fn with_record_protection(self, protection: Arc<dyn commitment::RecordProtection>) -> Self {
        Self { protection: Some(protection), ..self }
    }

    /// Decodes a retained frame that already passed the log's seal and plaintext commitment checks.
    pub fn decode_record_frame(&self, bytes: &[u8]) -> Result<(FrameHeader, FrameCoordinates, Framed)> {
        let (stored, _) = commitment::StoredFrame::opened(bytes)?;
        let header = stored.opening.header;
        let framed = unframe_frame_payload(stored.ciphertext, &header)?;
        let coordinates = match &self.protection {
            Some(protection) => protection.coordinates(&header)?,
            None => header.coordinates()?,
        };
        Ok((header, coordinates, framed))
    }

    /// Rechecks the positioned operation of a frame already opened by the log.
    pub fn validate_retained_operation(
        &self, operation: &rtdb_format::log_record::Record, header: &FrameHeader, at: Lsn,
    ) -> Result<()> {
        self.record_facts().require_extension()?;
        self.protection.as_ref().ok_or_else(rtdb_format::log_record::extension_unsupported)?
            .validate_retained_operation(operation, header, at)
    }

    /// The protection this log seals and opens its frames under: what a stage-2 shard's own database seals its frames
    /// under too, its keyring units named by the database and the stream (SHARD-v1 §3 step 4, §9 stage 2).
    pub fn protection(&self) -> Option<Arc<dyn commitment::RecordProtection>> { self.protection.clone() }

    pub fn set_fork_birth(&mut self, cut: rtdb_history::lineage::ForkedBirth, sealed_filter: Option<Bytes>) {
        self.fork_birth = Some((cut, sealed_filter));
    }

    pub fn fork_birth(&self) -> Option<rtdb_history::lineage::ForkedBirth> {
        self.fork_birth.as_ref().map(|(cut, _)| *cut)
    }

    /// The number this log is traced and acknowledged under: its database id.
    pub fn number(&self) -> u128 {
        self.database.as_u128()
    }

    /// This log with its appends going to `seat`'s segment.
    pub fn seated(&self, seat: SeatedLog) -> Self {
        let replication = seat.log.verifier.replication();
        Self { seat: Some(seat), replication, ..self.clone() }
    }

    pub fn seat(&self) -> Option<&SeatedLog> { self.seat.as_ref() }

    pub fn replication(&self) -> logkeeper_contract::Replication {
        self.seat.as_ref().map_or(self.replication, |seat| seat.log.verifier.replication())
    }

    /// The seat a page, an append or a drop goes through: a database with none reads only what storage holds.
    fn seated_on(&self) -> SegmentLogResult<&SeatedLog> {
        self.seat.as_ref().ok_or(SegmentLogError::Unavailable)
    }

    /// The cell's limits the seat's log names: none without a seat.
    fn seat_limits(&self) -> Option<crate::CellLimits> {
        self.seat.as_ref().map(|seat| seat.log.limits)
    }

    /// How long a silent writer may go on acting before another node's fence is admitted: the cell's `q`, or 0 when
    /// unseated.
    pub fn quiet_micros(&self) -> u64 {
        self.seat_limits().map_or(0, |limits| limits.quiet_micros)
    }

    /// The largest record the log names for envelopes to fit under.
    pub fn max_record_bytes(&self) -> Option<usize> {
        self.seat_limits().map(|limits| limits.max_record_bytes)
    }

    /// The retained bytes the log lets one database hold.
    pub fn quota_bytes(&self) -> Option<u64> {
        self.seat_limits().map(|limits| limits.quota_bytes)
    }

    /// The cell's limits a write or key rotation is decided under. Requires a seated log with positive limits.
    pub fn cell_limits(&self) -> Result<crate::CellLimits> {
        match self.seat_limits() {
            Some(limits) if limits.quiet_micros > 0 && limits.max_record_bytes > 0 && limits.quota_bytes > 0 => Ok(limits),
            _ => Err(cell_limits_unset()),
        }
    }

    /// The head by the one reader rule, or `Fenced` once a successor holds the log.
    pub async fn head(&self) -> SegmentLogResult<Lsn> {
        match self.fresh_head().await? {
            FreshHead::Held { head, .. } => Ok(head),
            FreshHead::Fenced => Err(SegmentLogError::Fenced),
            FreshHead::Uncommitted => Err(SegmentLogError::Unavailable),
        }
    }

    /// The head by the one reader rule: a `Log::fresh` round sent after this call began, answered by an all-unfenced
    /// quorum with `commit ≥ target`. Never the seat's cached segment, which a successor may have fenced.
    pub async fn fresh_head(&self) -> SegmentLogResult<FreshHead> {
        let seat = self.seated_on()?;
        let before = seat.stand();
        let fresh = seat.log.head_reads.fresh(&seat.log.db).await;
        // A roll of this seat installs its fresh segment before it publishes it: a round that found another segment
        // than the published one waits for the roll in flight before it reads the seat as fenced.
        let own = match &fresh {
            Ok(Fresh::Hot { segment, .. }) if segment.id != seat.writer.stand().segment.id => seat.writer.settled().await,
            _ => seat.writer.stand(),
        };
        match fresh {
            Ok(Fresh::Hot { segment, query, .. }) if segment.id == own.segment.id => {
                if !query.committed() {
                    return Ok(FreshHead::Uncommitted);
                }
                Ok(FreshHead::Held { head: query.target, last_masking: query.last_masking.min(query.target), epoch: seat.epoch })
            }
            Ok(Fresh::Hot { .. } | Fresh::Settled(_)) | Err(Refusal::Fenced) => {
                before.mark_fenced();
                Ok(FreshHead::Fenced)
            }
            // No round answers while the head still names a fenced segment no successor has replaced yet, nor while the
            // seat's own segment holds records above its commit. The seat's own fence is final, so it settles that this
            // seat no longer writes, though it answers no head; records above the commit are the tail moving.
            Err(Refusal::Unreachable) => match seat.log.segments.query(&own.segment).await {
                Ok(query) if query.fenced => {
                    own.mark_fenced();
                    Ok(FreshHead::Fenced)
                }
                Ok(query) if !query.committed() => Ok(FreshHead::Uncommitted),
                Ok(_) | Err(_) => Err(SegmentLogError::Unavailable),
            },
            Err(error) => Err(log_error(error)),
        }
    }

    /// The frame at `at` if its page still names the same retained floor and ends there.
    pub async fn unchanged_tail(&self, at: Lsn, floor: Lsn) -> Result<Option<Bytes>> {
        let page = match self.page(at, PAGE_SIZE, commitment::OpeningPurpose::Read).await {
            Ok(page) => page,
            Err(SegmentLogError::Trimmed { .. }) => return Ok(None),
            Err(error) => return Err(segment_log_error(error)),
        };
        Ok(page.unchanged_tail(at, floor))
    }

    async fn page(&self, from: Lsn, limit: usize, purpose: commitment::OpeningPurpose) -> SegmentLogResult<Page> {
        let seat = self.seated_on()?;
        let stand = seat.stand();
        let floor = stand.floor();
        let segments: Vec<_> = stand.newest_first().collect();
        for (newer, segment) in segments.iter().enumerate() {
            if from < segment.genesis.base {
                continue;
            }
            let page = match seat.log.segments.read(segment, from, limit).await {
                Ok(page) => page,
                // A fenced predecessor tail segment whose key `K_S` was tombstoned under a covering checkpoint
                // advances to its successor's base; callers still require a verified published root covering it.
                // Never guess `Trimmed` on the active segment (`newer == 0`) or on missing keeper state (`NotFound`).
                Err(Refusal::Punctured) if newer > 0 && segments[newer - 1].genesis.base > from => {
                    return Err(SegmentLogError::Trimmed { base: segments[newer - 1].genesis.base });
                }
                // Trimmed under a covering checkpoint: the keepers retain the segment from `base` (must exceed `from`).
                Err(Refusal::Trimmed { base }) => {
                    if base <= from {
                        return Err(SegmentLogError::Corrupted);
                    }
                    return Err(SegmentLogError::Trimmed { base });
                }
                Err(Refusal::Equivocated { sent, .. }) => return Err(self.commitment_fault(segment, from, *sent).await),
                Err(error) => return Err(log_error(error)),
            };
            let mut records = Vec::with_capacity(page.records.len());
            let mut batch = None::<logkeeper_contract::PlainBatch>;
            for (at, record) in page.records {
                if batch.as_ref().is_none_or(|batch| !batch.seal.holds(at)) {
                    batch = Some(match seat.log.segments.plain_batch(segment, at).await {
                        Ok(batch) => batch,
                        Err(Refusal::Equivocated { sent, .. }) => return Err(self.commitment_fault(segment, at, *sent).await),
                        Err(error) => return Err(log_error(error)),
                    });
                }
                let batch = batch.as_ref().expect("batch holding the record was read");
                let bytes = match self.open_frame_for(at, &record, segment, batch, purpose).await {
                    Ok(Some(bytes)) => bytes,
                    Ok(None) if records.is_empty() => return Err(SegmentLogError::Trimmed { base: Lsn(at.0.saturating_add(1)) }),
                    Ok(None) => break,
                    Err(SegmentLogError::Extension { .. }) if !records.is_empty() => break,
                    Err(error) => return Err(error),
                };
                records.push((at, bytes));
            }
            return Ok(Page { floor, head: page.committed, records });
        }
        Err(SegmentLogError::Trimmed { base: floor })
    }

    pub fn watch_applied(&self, applied: tokio::sync::watch::Receiver<Lsn>) -> AppliedWatch {
        AppliedWatch { applied, db_log: self.clone() }
    }

    /// Waits until `until` for a committed record after `applied`, sharing one
    /// log long poll among this log's concurrent waiters.
    /// A caught-up log holds the waiter until `until`: the poll repeats with bounded exponential backoff, never spinning.
    pub async fn wait_after(&self, applied: Lsn, until: tokio::time::Instant) -> Result<()> {
        let tail = &*self.tail;
        let mut found = tail.found.subscribe();
        // Only a poll that ends after this wait began counts.
        found.mark_unchanged();
        loop {
            let ended = tail.ended.notified();
            tokio::pin!(ended);
            ended.as_mut().enable();
            if let Ok(guard) = tail.polling.try_lock() {
                let _polling = Polling { guard: Some(guard), ended: &tail.ended };
                return self.poll_after(applied, until).await;
            }
            tokio::select! {
                _ = found.changed() => {
                    if *found.borrow_and_update() > applied.0 {
                        return Ok(());
                    }
                }
                _ = &mut ended => {}
                _ = tokio::time::sleep_until(until) => return Ok(()),
            }
        }
    }

    /// The shared poll: reads the log after `applied` until it holds a record or `until` passes, publishing each
    /// committed position it finds so waiters behind a lower position wake without polling themselves.
    async fn poll_after(&self, applied: Lsn, until: tokio::time::Instant) -> Result<()> {
        poll_committed(&self.tail.found, applied, until, move || self.committed_after(applied)).await
    }

    /// The highest position the log holds committed, read by one page after `applied`: past `applied` when a record
    /// follows it. A reader below the retained floor also has a record to apply.
    async fn committed_after(&self, applied: Lsn) -> Result<Lsn> {
        let from = next(applied)?;
        match self.page(from, 1, commitment::OpeningPurpose::Read).await {
            Ok(page) if page.records.is_empty() => Ok(page.head.min(applied)),
            Ok(page) => Ok(page.head.max(from)),
            Err(SegmentLogError::Trimmed { .. }) => Ok(from),
            Err(error) => Err(segment_log_error(error)),
        }
    }

    /// Attempts the fenced tail segments within the checkpoint and the writer's read bound, oldest first.
    /// Each drop must obtain admission and settle independently, and the first that does not drop stops the pass.
    pub async fn drop_covered<Drop>(
        &self, coverage: &logkeeper_contract::Checkpoint, through: Lsn,
        drop_segment: impl Fn(SegmentRef, Lsn) -> Drop + Send,
    ) -> std::result::Result<(), DropCoveredError>
    where
        Drop: Future<Output = std::result::Result<DropDisposition, DropCoveredError>> + Send,
    {
        let seat = self.seated_on().map_err(DropCoveredError::Log)?;
        let stand = seat.stand();
        let bases = stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment)).map(|segment| segment.genesis.base);
        // Drops stay an oldest-first prefix of the tail: a failover's predecessor walk stops at the first dropped
        // segment, so a segment left behind an undropped older one would leave no writer's tail holding the older.
        let mut dropped = Vec::new();
        let mut failure = None;
        for (segment, next) in stand.tail.iter().zip(bases) {
            let end = Lsn(next.0.saturating_sub(1));
            if end > coverage.through.min(through) {
                break;
            }
            match drop_segment(segment.clone(), end).await {
                Ok(DropDisposition::Dropped) => dropped.push(segment.id),
                Ok(DropDisposition::StillNeeded | DropDisposition::Pending) => break,
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        seat.writer.forget(&dropped);
        failure.map_or(Ok(()), Err)
    }

    /// Samples the seated log's keepers for an on-demand Beacon, validating
    /// X-7 clock bounds and cluster consistency using a suspend-counting round
    /// timer before returning.
    pub async fn sample_idle_time(&self) -> Result<IdleTimeSample> {
        let seat = self.seated_on().map_err(segment_log_error)?;
        let segment = seat.segment();
        let timer = crate::time::RoundTimer::start();
        let stamps = seat.log.fresh_stamps(&segment).await?;
        let round_duration_us = timer.elapsed_us();
        let nonce = stamps.nonce.as_ref()
            .ok_or_else(|| crate::time::unwitnessed("an idle stamp round has no challenge"))?;
        let live_bounds = seat.log.clock_bounds();
        let rate_only = logkeeper_contract::ClockBounds {
            max_behind_us: 0,
            max_ahead_us: 0,
            max_rate_ppm: live_bounds.max_rate_ppm,
        };
        // Enforce cluster consistency under each keeper's own signed skew bounds
        // (never letting a looser local config mask keeper disagreement), then
        // derive conservative live online bounds under `configured ∪ observed`.
        let _ = stamps.online_bounds(
            &segment.genesis.header(),
            nonce,
            seat.log.verifier.as_ref(),
            round_duration_us,
            rate_only,
        ).map_err(crate::time::unwitnessed)?;
        let online = stamps.online_bounds(
            &segment.genesis.header(),
            nonce,
            seat.log.verifier.as_ref(),
            round_duration_us,
            live_bounds,
        ).map_err(crate::time::unwitnessed)?;
        if let Some(signed) = stamps.clock_bounds() {
            seat.log.observe_clock_bounds(signed);
        }
        let mut chains = std::collections::BTreeMap::new();
        chains.insert(segment.genesis.predecessor_end(), logkeeper_contract::chain_base(segment.id));
        for stamp in &stamps.stamps {
            let chain = match chains.get(&stamp.accepted) {
                Some(chain) => *chain,
                None => {
                    let seal = seat.writer.committed_seal(stamp.accepted).await.map_err(crate::time::unwitnessed)?;
                    if seal.last != stamp.accepted || !seal.verifies_batch(&segment.genesis.header()) {
                        return Err(invalid_entry());
                    }
                    chains.insert(stamp.accepted, seal.chain);
                    seal.chain
                }
            };
            if chain != stamp.chain {
                return Err(invalid_entry());
            }
        }
        Ok(IdleTimeSample { database: self.database, stamps, online })
    }

    /// Seals a Beacon's checked time together with every unabsorbed append witness.
    pub async fn frame_idle_beacon(
        &self, at: Lsn, coordinates: rtdb_history::frame_header::FrameCoordinates, epoch: WriterEpoch,
        record: &[u8], sample: IdleTimeSample,
    ) -> Result<PreparedFrame> {
        let seat = self.seated_on().map_err(segment_log_error)?;
        let stand = seat.stand();
        if sample.database != self.database || sample.stamps.segment != stand.segment.id {
            return Err(crate::no_writer());
        }
        let mut rounds = seat.witnessed.unfolded_rounds(at);
        rounds.push(rtdb_history::frame_header::IdleRound { through: at, stamps: sample.stamps });
        let tail: std::collections::BTreeMap<_, _> = rounds.iter().map(|round| round.stamps.segment).filter(|id| *id != stand.segment.id)
            .collect::<std::collections::BTreeSet<_>>().into_iter()
            .map(|id| stand.tail.iter().find(|segment| segment.id == id)
                .map(|segment| (id, segment.genesis.header())).ok_or_else(crate::no_writer))
            .collect::<Result<_>>()?;
        let floor = seat
            .log
            .clock_bounds()
            .union(sample.online.clock_bounds())
            .unwrap_or_else(|| seat.log.clock_bounds());
        let proven = rtdb_history::frame_header::derive_idle_witness(
            &stand.segment.genesis.header(),
            (!tail.is_empty()).then_some(&tail),
            &rounds,
            at,
            seat.log.verifier.as_ref(),
            floor,
        ).ok_or_else(invalid_entry)?;
        let header = HeaderInput::Idle {
            time: rtdb_value::timestamp::Timestamp(proven.as_micros()),
            floor,
            rounds,
            tail,
        };
        let plain = PreparedPlain::new(epoch, record, Vec::new())?;
        self.seal_plain(&stand, at, coordinates, plain, false, header).await
    }

    /// The log record carrying `record`, a writer's encoded record, under `epoch` at `lsn`, with the witnesses it folds.
    /// `coordinates` place it on the version line; its header carries them, and its seal binds them.
    /// A seated writer's entry folds its seat's unfolded witness, which the writer applies too, so it applies the same
    /// witness replay will; one that does not `fold_witness` carries none.
    /// `masking` is the writer's classification of the record (CONTRACT §5a), which the log marks on the entry.
    pub async fn frame(
        &self, lsn: Lsn, coordinates: FrameCoordinates, epoch: WriterEpoch, record: &[u8], fold_witness: bool,
        masking: bool, header: HeaderInput<'_>,
    ) -> Result<PreparedFrame> {
        let plain = self.prepare_plain(lsn, epoch, record, fold_witness)?;
        let stand = self.seated_on().map_err(segment_log_error)?.stand();
        self.seal_plain(&stand, lsn, coordinates, plain, masking, header).await
    }

    /// Every eligible frame carries outstanding witnesses until a carrying append commits.
    pub fn capture_frame(self: &Arc<Self>, at: Lsn, coordinates: FrameCoordinates, fold_witness: bool) -> Result<CapturedFrame> {
        let seat = self.seated_on().map_err(segment_log_error)?;
        let witnessed = if fold_witness { seat.witnessed.unfolded(at) } else { Vec::new() };
        Ok(CapturedFrame { log: Arc::clone(self), stand: seat.stand(), at, coordinates, witnessed })
    }

    /// Frames the record and folds the seat's outstanding witnesses when requested by the appender.
    pub fn prepare_plain(&self, lsn: Lsn, epoch: WriterEpoch, record: &[u8], fold_witness: bool) -> Result<PreparedPlain> {
        let witnessed = match &self.seat {
            Some(seat) if fold_witness => seat.witnessed.unfolded(lsn),
            _ => Vec::new(),
        };
        PreparedPlain::new(epoch, record, witnessed)
    }

    async fn seal_plain(
        &self, stand: &crate::seat::Stand, lsn: Lsn, coordinates: FrameCoordinates, plain: PreparedPlain, masking: bool, header: HeaderInput<'_>,
    ) -> Result<PreparedFrame> {
        use commitment::SealHeader;

        let protection = self.protection.as_ref().ok_or_else(crate::no_writer)?;
        let seat = self.seated_on().map_err(segment_log_error)?;
        let genesis = &stand.segment.genesis;
        let segment = genesis.id();
        let address = coordinates.address(lsn)?;
        let (opening, ciphertext, restore_opening) = match header {
            HeaderInput::Genesis { birth, filter } => {
                let filter = match filter {
                    Some(filter) => {
                        let staged = self.fork_birth.as_ref().and_then(|(_, staged)| staged.as_deref())
                            .ok_or_else(crate::seal_pack::malformed)?;
                        Some((filter, staged))
                    }
                    None => None,
                };
                let encode = |digest, derived| {
                    if birth.filter_digest() != derived {
                        return Err(crate::seal_pack::malformed());
                    }
                    Ok(FrameHeader::Genesis { segment, birth, coordinates, digest })
                };
                protection.seal(lsn, address, SealHeader::Genesis { filter, encode: &encode }, plain.bytes()).await?
            }
            HeaderInput::Idle { time, floor, rounds, tail } => {
                let encode = |digest| {
                    let header = FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: rounds.clone(),
                        time: ContinuingTime::Idle(time), coordinates, digest,
                        commitment: HeaderCommitment::idle(floor, tail.clone()) });
                    header.checked_idle_witness(&genesis.header(), lsn, seat.log.verifier.as_ref()).ok_or_else(invalid_entry)?;
                    Ok(header)
                };
                protection.seal(lsn, address, SealHeader::Continuing(&encode), plain.bytes()).await?
            }
            HeaderInput::Continuing { time } => {
                let encode = |digest| Ok(FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: Vec::new(),
                    time, coordinates, digest, commitment: None,
                }));
                protection.seal(lsn, address, SealHeader::Continuing(&encode), plain.bytes()).await?
            }
            HeaderInput::Restored { fields } => {
                let encode = |digest, restore| Ok(FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: Vec::new(),
                    time: ContinuingTime::Untimed, coordinates, digest,
                    commitment: Some(HeaderCommitment::Restore(restore)),
                }));
                protection.seal(lsn, address, SealHeader::Restored { fields, encode: &encode }, plain.bytes()).await?
            }
        };
        plain.finish_frame(opening, ciphertext, restore_opening, masking)
    }

    pub async fn open_restore_opening(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
    ) -> SegmentLogResult<Option<rtdb_history::frame_header::RestoredRecordOpening>> {
        let (frame, protection) = self.verified_record(at, record, segment, batch).await?;
        match protection.open_restore_opening(at, &frame.opening, &record.plain_commit, frame.ciphertext, self.record_facts()).await {
            Ok(opening) => Ok(opening),
            Err(error) if error.is(&Kind::Fault(FaultKind::PlainCommitment)) => Err(self.commitment_fault(segment, at, batch.seal).await),
            Err(error) if error.category() == AnomalyCategory::Unavailable => Err(SegmentLogError::Unavailable),
            Err(error) => Err(ExtensionKind::from_opening_error(error, at)),
        }
    }

    pub async fn open_frame(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
    ) -> SegmentLogResult<Option<Bytes>> {
        self.open_frame_for(at, record, segment, batch, commitment::OpeningPurpose::Read).await
    }

    async fn open_frame_for(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
        purpose: commitment::OpeningPurpose,
    ) -> SegmentLogResult<Option<Bytes>> {
        let (frame, protection) = self.verified_record(at, record, segment, batch).await?;
        let Some(plain) = self.open_verified(at, record, segment, batch, &frame, protection, purpose).await? else { return Ok(None); };
        commitment::StoredFrame { opening: frame.opening, ciphertext: &plain }.encode_opened(record.bytes.len())
            .map(Some).map_err(|_| SegmentLogError::Corrupted)
    }

    async fn open_verified(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
        frame: &commitment::StoredFrame<'_>, protection: &dyn commitment::RecordProtection, purpose: commitment::OpeningPurpose,
    ) -> SegmentLogResult<Option<Bytes>> {
        if frame.opening.header.idle_witness().is_some() {
            let seat = self.seated_on()?;
            if frame.opening.header.checked_idle_witness(
                &segment.genesis.header(),
                at,
                seat.log.verifier.as_ref(),
            ).is_none() {
                return Err(SegmentLogError::Corrupted);
            }
        }
        match protection.open(at, &frame.opening, &record.plain_commit, frame.ciphertext, self.record_facts(), purpose).await {
            Ok(plain) => Ok(plain),
            Err(error) if error.is(&Kind::Fault(FaultKind::PlainCommitment)) => Err(self.commitment_fault(segment, at, batch.seal).await),
            Err(error) if error.category() == AnomalyCategory::Unavailable => Err(SegmentLogError::Unavailable),
            Err(error) => Err(ExtensionKind::from_opening_error(error, at)),
        }
    }

    /// Validate the stored envelope before asking the stream's interpreter to admit its header.
    async fn verified_record<'a>(
        &self, at: Lsn, record: &'a KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
    ) -> SegmentLogResult<(commitment::StoredFrame<'a>, &dyn commitment::RecordProtection)> {
        let frame = match commitment::verify_stored_frame(segment, at, record, batch, self.replication()) {
            Ok((ciphertext, verified)) => commitment::StoredFrame { opening: verified.into_opening(), ciphertext },
            Err(_) => return Err(self.commitment_fault(segment, at, batch.seal).await),
        };
        let header = &frame.opening.header;
        let Some(protection) = self.protection.as_deref() else {
            return Err(if header.requires_extension() { SegmentLogError::Extension { at, kind: ExtensionKind::Frame } } else { SegmentLogError::Corrupted });
        };
        if header.requires_extension() {
            match protection.coordinates(header).and_then(|coordinates| coordinates.address(at)) {
                Ok(_) => (),
                Err(error) if error.code == rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED =>
                    return Err(SegmentLogError::Extension { at, kind: ExtensionKind::Frame }),
                Err(_) => return Err(self.commitment_fault(segment, at, batch.seal).await),
            }
        }
        Ok((frame, protection))
    }

    async fn commitment_fault(&self, segment: &SegmentRef, at: Lsn, seal: BatchSeal) -> SegmentLogError {
        if let Some(seat) = &self.seat { drop(seat.writer.withdraw().await); }
        if let Some(protection) = &self.protection { protection.fault(segment, at, seal).await; }
        SegmentLogError::Equivocated { held: None, sent: seal }
    }

    pub async fn puncture_frame(&self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch) -> Result<()> {
        let (frame, protection) = self.verified_record(at, record, segment, batch).await.map_err(segment_log_error)?;
        let fault = match self.open_verified(at, record, segment, batch, &frame, protection, commitment::OpeningPurpose::Read).await {
            Ok(None) => return Ok(()),
            Ok(Some(_)) => None,
            Err(error @ SegmentLogError::Equivocated { .. }) => Some(error),
            Err(error) => return Err(segment_log_error(error)),
        };
        protection.puncture(at, &frame.opening, frame.ciphertext, self.record_facts()).await?;
        match fault {
            Some(error) => Err(segment_log_error(error)),
            None => Ok(()),
        }
    }

    /// The one append path with nothing in flight: [`Self::send`], waiting for room while the seat is full, then the
    /// batch's outcome. An error may leave a committed prefix: the caller reads the head, then resends the identical
    /// remainder or withdraws.
    pub async fn append(&self, records: Vec<(Lsn, KeeperRecord)>) -> SegmentLogResult<Lsn> {
        self.append_witnessed(records).await.map(|(head, _)| head)
    }

    /// As `append`, with the signed positions of its final group.
    pub async fn append_witnessed(
        &self, records: Vec<(Lsn, KeeperRecord)>,
    ) -> SegmentLogResult<(Lsn, Option<Stamps>)> {
        let records = Arc::new(records);
        loop {
            match self.send_shared(Arc::clone(&records), AppendKind::Other).await? {
                Claim::Sent(pending) => return pending.await.map_err(AppendFailure::into_error),
                Claim::Busy => self.ready().await,
            }
        }
    }

    /// Resolves once [`Self::send`] would claim: the seat's capability is free and has room (`Seat::ready`). A caller
    /// with batches in flight awaits the oldest of them instead.
    pub async fn ready(&self) {
        if let Some(seat) = &self.seat {
            seat.writer.ready().await;
        }
    }

    /// Logkeeper API-v1 §5.4: claims `records`, each at its position, the first after every batch claimed before, and
    /// sends them without waiting for their outcome, so several batches may be in flight. A batch is split only at the
    /// log's record and byte limits, each group one Logkeeper append; the [`SegmentPending`] resolves once every group
    /// returned, in position order.
    ///
    /// [`Claim::Busy`] claims nothing: the seat is rolling or full. A refusal of the first group claims nothing and is
    /// returned here. Once a group is claimed, the batch is the caller's: a later group waits for room in the seat's
    /// pipeline. After a busy or expired group the pending batch refills freed slots with segment-bound frames
    /// and sends unframed groups through the rolling [`Seat::append`] with no outstanding sends.
    /// [`SegmentPending::holds`] prevents the caller from sending behind that suffix. Any other refusal
    /// of a later group leaves the batch partly sent, so its outcome is unknown.
    ///
    /// [`Seat::append`]: crate::seat::Seat::append
    pub async fn send(&self, records: Vec<(Lsn, KeeperRecord)>, kind: AppendKind) -> SegmentLogResult<Claim> {
        self.send_shared(Arc::new(records), kind).await
    }

    /// Retains the caller's exact batch across retries. Only the Logkeeper port needs
    /// owned record descriptors, whose Bytes share the sealed payloads.
    pub async fn send_shared(&self, records: Arc<Vec<(Lsn, KeeperRecord)>>, kind: AppendKind) -> SegmentLogResult<Claim> {
        self.send_shared_with_ceiling(records, kind, None).await
    }

    pub async fn send_shared_with_ceiling(
        &self, records: Arc<Vec<(Lsn, KeeperRecord)>>, kind: AppendKind, max_wall_us: Option<i64>,
    ) -> SegmentLogResult<Claim> {
        let seat = self.seated_on()?;
        let mut groups = append_group_ranges(&records)?.into_iter();
        let last = records.last().ok_or(SegmentLogError::Unavailable)?.0;
        let mut sent = Vec::new();
        let mut deferred = Vec::new();
        let mut refused = None;
        while let Some(range) = groups.next() {
            let group = &records[range.clone()];
            let at = group[0].0;
            match seat.writer.send_group(group, kind, max_wall_us).await {
                Ok(pending) => sent.push((at, Lsn(at.0 + (group.len() as u64 - 1)), pending)),
                Err(WriteError::Definite(Refusal::Busy)) if sent.is_empty() => return Ok(Claim::Busy),
                Err(WriteError::Definite(Refusal::Expired | Refusal::Busy)) => {
                    deferred.push(range);
                    deferred.extend(groups.by_ref());
                }
                Err(error) if sent.is_empty() => return Err(write_error(error)),
                Err(error) => refused = Some(error),
            }
            if refused.is_some() || !deferred.is_empty() {
                break;
            }
        }
        let holds = !deferred.is_empty();
        let (writer, witnessed) = (Arc::clone(&seat.writer), Arc::clone(&seat.witnessed));
        let log = seat.log.clone();
        let quorum = Acknowledgement { seat: Arc::clone(&writer), verifier: Arc::clone(&seat.log.verifier), max_wall_us };
        let faulty = seat.log.verifier.replication().clock_fault_tolerance();
        let outcome = async move {
            let quorum: &dyn Acknowledges = &quorum;
            let mut landed = Landed::default();
            let result = async {
                if sent.len() == 1 && !holds && refused.is_none() {
                    let (at, expected, pending) = sent.pop().expect("one sent group");
                    landed.group(quorum, at, expected, pending.await)?;
                    return Ok(());
                }
                let mut inflight = sent.into_iter().map(|(at, expected, pending)| delivery(at, expected, pending))
                    .collect::<FuturesOrdered<_>>();
                if let Some(error) = refused {
                    landed.drain(quorum, &mut inflight).await?;
                    return Err(AppendFailure::Unknown(write_error(error)));
                }
                // The first deferred send already encountered Busy or Expired. Release one
                // slot before retrying it, keeping the rest of the prefix in flight.
                if holds && let Some((first, last, outcome)) = inflight.next().await {
                    landed.group(quorum, first, last, outcome)?;
                }
                for range in deferred {
                    let group = &records[range];
                    let at = group[0].0;
                    // A frame bound to this segment cannot roll on pending expiry. Refill the
                    // seat in order, never waiting for the capability while still holding it.
                    let expected = Lsn(at.0 + (group.len() as u64 - 1));
                    if commitment::StoredFrame::bound_segment(&group[0].1.bytes).is_some() {
                        loop {
                            match writer.send_group(group, kind, max_wall_us).await {
                                Ok(pending) => inflight.push_back(delivery(at, expected, pending)),
                                Err(WriteError::Definite(Refusal::Busy)) => {
                                    if let Some((first, last, outcome)) = inflight.next().await {
                                        landed.group(quorum, first, last, outcome)?;
                                    } else {
                                        writer.ready().await;
                                    }
                                    continue;
                                }
                                Err(error) => {
                                    landed.drain(quorum, &mut inflight).await?;
                                    landed.group(quorum, at, expected, Err(error))?;
                                }
                            }
                            break;
                        }
                        continue;
                    }
                    landed.drain(quorum, &mut inflight).await?;
                    let packet = group.iter().map(|(_, record)| record.clone()).collect();
                    landed.group(quorum, at, expected, writer.append_with_ceiling(at, packet, kind, max_wall_us).await)?;
                }
                landed.drain(quorum, &mut inflight).await
            }.await;
            let completed = writer.append_tick();
            CompletedAppend { writer, log, witnessed, faulty, landed, result, completed }
        };
        Ok(Claim::Sent(SegmentPending { last, holds, outcome: Box::pin(outcome) }))
    }
}

/// [`SegmentLog::send`]'s answer: the batch is in flight, or nothing was claimed while the seat is rolling or full.
#[must_use]
pub enum Claim {
    Sent(SegmentPending),
    Busy,
}

/// One batch in flight on the seat (Logkeeper API-v1 §5.4).
/// Observe claims oldest first, either by awaiting them directly or by observing their completions.
/// Dropping a pending batch does not withdraw the claim.
#[must_use = "dropping a SegmentPending does not withdraw its batch; await it to learn its outcome"]
pub struct SegmentPending {
    last: Lsn,
    holds: bool,
    outcome: std::pin::Pin<Box<dyn Future<Output = CompletedAppend> + Send>>,
}

impl SegmentPending {
    /// The batch's last position.
    pub fn last(&self) -> Lsn { self.last }

    /// A deferred suffix still owns the next positions. Nothing may be sent behind it until it returns.
    pub fn holds(&self) -> bool { self.holds }

    /// Drive the claimed groups without publishing their witnesses to the writer.
    /// The ordered owner must observe every completion in claim order, including failures.
    pub async fn complete(self) -> CompletedAppend { self.outcome.await }
}

impl Future for SegmentPending {
    type Output = std::result::Result<(Lsn, Option<Stamps>), AppendFailure>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        self.outcome.as_mut().poll(cx).map(CompletedAppend::observe)
    }
}

impl fmt::Debug for SegmentPending {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("SegmentPending").field("last", &self.last).field("holds", &self.holds).finish_non_exhaustive()
    }
}

/// How a sent batch failed (Logkeeper API-v1 §5.2, §5.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendFailure {
    /// No member holds any of the batch: its positions may be claimed again, from its first, once the writer takes
    /// them (after a failure nothing of which was sent, the writer's claim position rewound there).
    Definite(SegmentLogError),
    /// Some of the batch may be held, or part of it committed: only the writer's reseal settles it, at the recovered
    /// end. An equivocation is always this.
    Unknown(SegmentLogError),
}

impl AppendFailure {
    pub fn of(error: WriteError) -> Self {
        match error {
            WriteError::Definite(Refusal::Equivocated { held, sent }) => {
                Self::Unknown(SegmentLogError::Equivocated { held: held.map(|held| *held), sent: *sent })
            }
            WriteError::Definite(refusal) => Self::Definite(log_error(refusal)),
            error @ WriteError::Unknown(_) => Self::Unknown(write_error(error)),
        }
    }

    pub fn into_error(self) -> SegmentLogError {
        match self {
            Self::Definite(error) | Self::Unknown(error) => error,
        }
    }
}

type Delivery = (Lsn, Lsn, WriteResult<logkeeper_contract::Appended>);

/// Carry the requested span through concurrent polling for ordered validation.
async fn delivery(at: Lsn, expected: Lsn, pending: logkeeper_contract::Pending) -> Delivery {
    (at, expected, pending.await)
}

/// A completed claim still awaiting ordered observation by its owner.
#[must_use]
pub struct CompletedAppend {
    writer: Arc<crate::seat::Seat>,
    log: crate::DatabaseLog,
    witnessed: Arc<crate::WitnessedTime>,
    faulty: usize,
    landed: Landed,
    result: std::result::Result<(), AppendFailure>,
    completed: rtdb_effects::Tick,
}

impl CompletedAppend {
    /// Monotonic time since the final group or failure returned, including any wait behind older claims.
    pub fn observation_delay(&self) -> std::time::Duration {
        self.writer.append_tick().saturating_duration_since(self.completed)
    }

    /// Fold even the committed prefix of a failed batch before returning its exact error,
    /// propagating every verified append acknowledgement's signed `ClockBounds` to the pool.
    pub fn observe(self) -> std::result::Result<(Lsn, Option<Stamps>), AppendFailure> {
        for group in self.landed.prefix.iter().chain(self.landed.last.iter()) {
            if let Some(bounds) = group.stamps.as_ref().and_then(Stamps::clock_bounds) {
                self.log.observe_clock_bounds(bounds);
            }
        }
        self.landed.observe(&self.witnessed, self.faulty, self.log.clock_bounds(), self.result)
    }
}

/// One group's committed range, with stamps only if they passed the quorum and chain checks.
struct CommittedGroup {
    at: Lsn,
    through: Lsn,
    stamps: Option<Stamps>,
}

/// Keep the common single group inline. Only split batches need storage for a prefix.
#[derive(Default)]
struct Landed {
    prefix: Vec<CommittedGroup>,
    last: Option<CommittedGroup>,
}

/// Whether `ack` is acknowledgement evidence for one of this seat's own segments: the capability's segment or one it
/// rolled off in place, never a predecessor writer's tail segment or another database's. Logkeeper's
/// [`Appended::verify`](logkeeper_contract::Appended::verify) binds it to that segment's genesis (database, writer
/// tenure, distinct members), its exact chain at `end` and above it, at least a quorum, and the ceiling.
/// Check every physical group, including those sent under a row-deadline reservation.
pub fn acknowledged(
    stand: &crate::seat::Stand, verifier: &dyn logkeeper_contract::IdentityVerifier,
    ack: &logkeeper_contract::Appended, max_wall_us: Option<i64>,
) -> bool {
    let id = ack.stamps.segment;
    stand.owns_segment(id)
        && std::iter::once(&stand.segment).chain(&stand.tail).find(|segment| segment.id == id)
            .is_some_and(|segment| ack.verify(&segment.genesis.header(), verifier, max_wall_us))
}

/// The acknowledgement check of one seat's sent groups, carried into its completion.
pub(crate) trait Acknowledges: Sync {
    fn acknowledges(&self, ack: &logkeeper_contract::Appended) -> bool;
}

struct Acknowledgement {
    seat: Arc<crate::seat::Seat>,
    verifier: Arc<dyn logkeeper_contract::IdentityVerifier>,
    max_wall_us: Option<i64>,
}

impl Acknowledges for Acknowledgement {
    fn acknowledges(&self, ack: &logkeeper_contract::Appended) -> bool {
        acknowledged(&self.seat.stand(), self.verifier.as_ref(), ack, self.max_wall_us)
    }
}

impl Landed {
    async fn drain(
        &mut self, quorum: &dyn Acknowledges, inflight: &mut FuturesOrdered<impl Future<Output = Delivery>>,
    ) -> std::result::Result<(), AppendFailure> {
        while let Some((first, last, outcome)) = inflight.next().await {
            self.group(quorum, first, last, outcome)?;
        }
        Ok(())
    }

    /// Only a refusal before any committed group can leave the entire claim definitely absent.
    fn group(
        &mut self, quorum: &dyn Acknowledges, at: Lsn, expected: Lsn, outcome: WriteResult<logkeeper_contract::Appended>,
    ) -> std::result::Result<(), AppendFailure> {
        let appended = match outcome {
            Ok(appended) => appended,
            Err(error) if self.last.is_none() => return Err(AppendFailure::of(error)),
            Err(error) => return Err(AppendFailure::Unknown(write_error(error))),
        };
        let through = appended.end;
        if let Some(previous) = self.last.take() {
            self.prefix.push(previous);
        }
        if !quorum.acknowledges(&appended) {
            self.last = Some(CommittedGroup { at, through, stamps: None });
            return Err(AppendFailure::Unknown(SegmentLogError::Corrupted));
        }
        self.last = Some(CommittedGroup { at, through, stamps: Some(appended.stamps) });
        if appended.end != expected {
            return Err(AppendFailure::Unknown(SegmentLogError::Unavailable));
        }
        Ok(())
    }

    fn observe(
        self,
        time: &crate::WitnessedTime,
        faulty: usize,
        bounds: logkeeper_contract::ClockBounds,
        result: std::result::Result<(), AppendFailure>,
    ) -> std::result::Result<(Lsn, Option<Stamps>), AppendFailure> {
        let head = self.last.as_ref().map(|last| (last.through, last.stamps.clone()));
        for CommittedGroup { at, through, stamps } in self.prefix.into_iter().chain(self.last) {
            time.committed(at, through);
            if let Some(stamps) = stamps {
                time.witnessed(through, stamps, faulty, bounds);
            }
        }
        result?;
        head.ok_or(AppendFailure::Unknown(SegmentLogError::Unavailable))
    }
}

/// The exact atomic keeper appends of an ordered set of prepared records, split at the keeper limits.
pub fn append_group_ranges(records: &[(Lsn, KeeperRecord)]) -> SegmentLogResult<Vec<std::ops::Range<usize>>> {
    let first = records.first().ok_or(SegmentLogError::Unavailable)?.0;
    let mut groups = Vec::new();
    let mut start = 0;
    let mut bytes = 0;
    for (index, (position, record)) in records.iter().enumerate() {
        if first.0.checked_add(index as u64) != Some(position.0) {
            return Err(SegmentLogError::Unavailable);
        }
        let size = record.bytes.len();
        if size > APPEND_BYTES {
            return Err(SegmentLogError::TooLarge { max: APPEND_BYTES });
        }
        if index - start == APPEND_RECORDS || bytes + size > APPEND_BYTES {
            groups.push(start..index);
            start = index;
            bytes = 0;
        }
        bytes += size;
    }
    groups.push(start..records.len());
    Ok(groups)
}

/// A seated read's refusal as the log reports it: a fenced segment is a successor's promise above `epoch`.
pub fn log_error(error: Refusal) -> SegmentLogError {
    match error {
        Refusal::Fenced => SegmentLogError::Fenced,
        Refusal::Expired => SegmentLogError::Expired,
        Refusal::WallAhead { wall_us } => SegmentLogError::WallAhead { wall_us },
        Refusal::Gap { accepted } => SegmentLogError::Conflict { head: accepted },
        Refusal::NotWriter => SegmentLogError::Unauthorized,
        Refusal::NotInScope => SegmentLogError::NotInScope,
        Refusal::StorageDenied { operation, object } => SegmentLogError::StorageDenied { operation, object },
        Refusal::Ended { current } => SegmentLogError::Ended {
            size: current.value.recorded(),
            split: matches!(current.value, logkeeper_contract::Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }),
        },
        Refusal::NotFound | Refusal::RetiredUnborn { .. } => SegmentLogError::NotFound,
        // A read maps them in `page`, which knows the position; no other call meets them.
        Refusal::Punctured => SegmentLogError::Unavailable,
        Refusal::Trimmed { base } => SegmentLogError::Trimmed { base },
        Refusal::TooLarge { max } => SegmentLogError::TooLarge { max },
        Refusal::MemoTooLarge { .. } => SegmentLogError::TooLarge { max: logkeeper_contract::MAX_TERMINAL_MEMO },
        Refusal::Full => SegmentLogError::Full,
        Refusal::PastEnd { last_allowed, end } => SegmentLogError::PastEnd { last_allowed, end },
        Refusal::Malformed | Refusal::EnvelopeMismatch { .. } => SegmentLogError::Malformed,
        Refusal::JudgeRefused { code, detail } => SegmentLogError::JudgeRefused { code, detail },
        Refusal::Corrupted | Refusal::InvalidSegmentKey => SegmentLogError::Corrupted,
        Refusal::Equivocated { held, sent } => SegmentLogError::Equivocated { held: held.map(|held| *held), sent: *sent },
        Refusal::NotSilent { .. }
        | Refusal::FormatUnsupported
        | Refusal::HeadMoved { .. }
        | Refusal::TailBeyondRoot { .. }
        | Refusal::RootBeyondTail { .. }
        | Refusal::UnprovenLoss
        | Refusal::ChainMismatch { .. }
        | Refusal::InvalidFence
        | Refusal::InvalidBasis
        | Refusal::ForkParent
        | Refusal::RootUnavailable
        | Refusal::NotLost
        | Refusal::Exists
        | Refusal::SegmentKeyConflict
        | Refusal::RetireUnbornConflict
        | Refusal::NotFenced
        | Refusal::Needed { .. }
        | Refusal::Busy
        | Refusal::EndMismatch { .. }
        | Refusal::CursorExpired { .. }
        | Refusal::Exhausted
        | Refusal::Uncommitted { .. }
        | Refusal::Unreachable => SegmentLogError::Unavailable,
    }
}

/// A seated write's failure. A definite refusal maps as [`log_error`]: nothing was applied, so a `Fenced` is a
/// successor's promise. An unknown outcome (Logkeeper's `Fenced` after the batch was sent, among others) is
/// `Unavailable`, never `Fenced`: the batch may be in the recovered end, which the writer's reseal settles before anything
/// is re-sent.
pub fn write_error(error: WriteError) -> SegmentLogError {
    match error {
        WriteError::Definite(refusal) => log_error(refusal),
        WriteError::Unknown(Unknown { cause: UnknownCause::Equivocated { held, sent } }) => {
            SegmentLogError::Equivocated { held: held.map(|held| *held), sent: *sent }
        }
        WriteError::Unknown(_) => SegmentLogError::Unavailable,
    }
}

/// Entry framing v3 carries each round's folded interval at its original position.
const ENTRY_FORMAT: &[u8] = b"RTE\x03";

fn encode_entry(epoch: u64, witnessed: &[crate::FoldedWitness], record: &[u8]) -> Result<Vec<u8>> {
    let count = u32::try_from(witnessed.len()).map_err(|_| invalid_entry())?;
    let mut bytes = ENTRY_FORMAT.to_vec();
    bytes.extend_from_slice(&epoch.to_be_bytes());
    bytes.extend_from_slice(&count.to_be_bytes());
    for folded in witnessed {
        let (lo, hi) = folded.wire_bounds();
        bytes.extend_from_slice(&folded.through.0.to_be_bytes());
        bytes.extend_from_slice(&lo.to_be_bytes());
        bytes.extend_from_slice(&hi.to_be_bytes());
    }
    bytes.extend_from_slice(record);
    Ok(bytes)
}

fn invalid_entry() -> Anomaly {
    Anomaly::from_code(crate::errors::LOG_ENTRY, "A log entry's header is malformed")
}

fn decode_entry(bytes: &[u8]) -> Result<(u64, Vec<crate::FoldedWitness>, &[u8])> {
    fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
        let (value, rest) = bytes.split_first_chunk().ok_or_else(invalid_entry)?;
        *bytes = rest;
        Ok(*value)
    }

    let mut rest = bytes.strip_prefix(ENTRY_FORMAT).ok_or_else(invalid_entry)?;
    let epoch = u64::from_be_bytes(take(&mut rest)?);
    let count = u32::from_be_bytes(take(&mut rest)?) as usize;
    if count > rest.len() / 24 {
        return Err(invalid_entry());
    }
    let mut witnessed = Vec::with_capacity(count);
    for _ in 0..count {
        let through = Lsn(u64::from_be_bytes(take(&mut rest)?));
        let lo = i64::from_be_bytes(take(&mut rest)?);
        let hi = i64::from_be_bytes(take(&mut rest)?);
        let folded = crate::FoldedWitness::from_persisted(through, lo, hi).ok_or_else(invalid_entry)?;
        witnessed.push(folded);
    }
    Ok((epoch, witnessed, rest))
}

/// The entry `bytes` as [`SegmentLog::frame`] laid it out.
pub fn unframe(bytes: &[u8]) -> Result<Framed> {
    let (payload, _) = commitment::StoredFrame::opened(bytes)?;
    unframe_frame_payload(payload.ciphertext, &payload.opening.header)
}

pub fn unframe_frame_payload(bytes: &[u8], header: &FrameHeader) -> Result<Framed> {
    let mut entry = unframe_payload(bytes)?;
    if header.idle_witness().is_some() && !entry.witnessed.is_empty() {
        return Err(invalid_entry());
    }
    entry.witnessed.extend(idle_intervals(header));
    Ok(entry)
}

fn idle_intervals(header: &FrameHeader) -> impl Iterator<Item = crate::FoldedWitness> + '_ {
    let folded = header.idle_witness().zip(header.idle_rounds().last()).and_then(|(lo, fresh)| {
        let bounds = header.idle_rounds_clock_bounds()?;
        let bound = logkeeper_contract::SafeLowerBound::from_widened(lo.0, bounds)?;
        Some(crate::FoldedWitness::from_idle_lower(fresh.through, bound))
    });
    folded.into_iter()
}

pub fn unframe_payload(bytes: &[u8]) -> Result<Framed> {
    let (epoch, witnessed, record) = decode_entry(bytes)?;
    Ok(Framed { epoch: WriterEpoch(epoch), witnessed, record: unpack_record(record)? })
}

pub fn opened_charge(bytes: &[u8]) -> Result<u64> { commitment::StoredFrame::opened_charge(bytes) }

fn pack_record(bytes: &[u8]) -> Result<Vec<u8>> {
    if bytes.len() < APPEND_BYTES / 2 {
        return Ok(bytes.to_vec());
    }
    if bytes.len() > MAX_DECODED_RECORD_BYTES {
        return Err(segment_log_error(SegmentLogError::TooLarge { max: MAX_DECODED_RECORD_BYTES }));
    }
    let compressed = zstd::bulk::compress(&bytes, 1)
        .map_err(|error| Anomaly::from_code(crate::errors::LOG_RECORD_COMPRESSION, error.to_string()))?;
    let frame_length = COMPRESSED_RECORD_HEADER.len() + size_of::<u32>() + compressed.len();
    if frame_length >= bytes.len() {
        return Ok(bytes.to_vec());
    }
    let mut frame = Vec::with_capacity(frame_length);
    frame.extend_from_slice(COMPRESSED_RECORD_HEADER);
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(&compressed);
    Ok(frame)
}

fn unpack_record(bytes: &[u8]) -> Result<Vec<u8>> {
    let invalid = || Anomaly::from_code(crate::errors::LOG_RECORD_COMPRESSION, "Invalid compressed log record");
    match record_frame::split(bytes) {
        Frame::Plain(bytes) => Ok(bytes.to_vec()),
        Frame::Invalid => Err(invalid()),
        Frame::Compressed { bytes, length } => {
            let decoded = zstd::bulk::decompress(bytes, length).map_err(|_| invalid())?;
            if decoded.len() != length {
                return Err(invalid());
            }
            Ok(decoded)
        }
    }
}

pub fn next(lsn: Lsn) -> Result<Lsn> {
    replay_order::following(lsn.0)
        .map(Lsn)
        .ok_or_else(|| Anomaly::from_code(crate::errors::LOG_EXHAUSTED, "The log has no next position"))
}

pub fn cell_limits_unset() -> Anomaly {
    Anomaly::from_code(crate::errors::CELL_LIMITS_UNSET, "The log names no positive cell limits (record cap, quota and writer silence)")
}

pub fn log_regressed(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::LOG_REGRESSED, format!("The log regressed: {detail}"))
}

/// The log ends at `head`, below the `applied` position this process
/// already replayed.
pub fn log_head_regressed(head: Lsn, applied: Lsn) -> Anomaly {
    log_regressed(format!("it ends at {} but this process applied through {}", head.0, applied.0))
}

/// The log holds a different record at `at` than the one this process
/// applied there.
pub fn log_record_regressed(at: Lsn) -> Anomaly {
    log_regressed(format!("position {} holds a different record than the one this process applied", at.0))
}

pub fn segment_log_error(error: SegmentLogError) -> Anomaly {
    let code = match error {
        SegmentLogError::Extension { kind, .. } => return kind.anomaly(),
        SegmentLogError::JudgeRefused { code, detail } => return crate::refusal::judge_anomaly(&code, detail),
        SegmentLogError::Fenced | SegmentLogError::Unauthorized => crate::errors::WRITER_FENCED,
        SegmentLogError::NotInScope => crate::errors::LOG_SCOPE,
        SegmentLogError::StorageDenied { operation, object } => {
            return crate::log_error(Refusal::StorageDenied { operation, object });
        }
        SegmentLogError::WallAhead { .. } | SegmentLogError::PastEnd { .. } => crate::errors::REFUSED_CONFLICT,
        SegmentLogError::Expired => crate::errors::SEGMENT_EXPIRED,
        SegmentLogError::Ended { split: true, .. } => return Anomaly::ended(),
        SegmentLogError::Ended { split: false, .. } => crate::errors::DATABASE_ENDED,
        SegmentLogError::Conflict { .. } => crate::errors::LOG_CONFLICT,
        SegmentLogError::Trimmed { .. } => crate::errors::HISTORY_WINDOW,
        SegmentLogError::TooLarge { .. } => crate::errors::RECORD_TOO_LARGE,
        SegmentLogError::Full => crate::errors::LOG_FULL,
        SegmentLogError::NotFound => crate::errors::UNKNOWN_DATABASE,
        SegmentLogError::Unavailable => crate::errors::LOG_UNAVAILABLE,
        SegmentLogError::Malformed => crate::errors::LOG_MALFORMED_REQUEST,
        SegmentLogError::Corrupted => crate::errors::LOG_CORRUPTED,
        SegmentLogError::Equivocated { .. } => crate::errors::WRITER_EQUIVOCATED,
    };
    Anomaly::from_code(code, error.to_string())
}

/// The log's linearizable head and the last masking record at or below it, from one probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuorumHead {
    pub head: Lsn,
    pub last_masking: Lsn,
}

impl QuorumHead {
    /// Whether a head committed through `committed` reads every cut at or below it as this one does.
    pub fn agrees_through(self, committed: Lsn) -> Result<bool> {
        if self.head < committed {
            return Err(log_head_regressed(self.head, committed));
        }
        Ok(self.last_masking <= committed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct ProbeProtection {
        faults: std::sync::atomic::AtomicUsize,
        opened: std::sync::atomic::AtomicUsize,
        rejects_contents: bool,
        record_refusal: Option<Anomaly>,
    }

    #[async_trait::async_trait]
    impl commitment::RecordProtection for ProbeProtection {
        fn coordinates(&self, header: &FrameHeader) -> Result<FrameCoordinates> {
            if self.rejects_contents {
                return Err(Anomaly::from_code(rtdb_history::errors::FRAME_HEADER, "Invalid installed extension header"));
            }
            header.coordinates()
        }

        async fn seal(
            &self, _: Lsn, _: rtdb_history::frame_header::FrameAddress, _: commitment::SealHeader<'_>, _: &[u8],
        ) -> Result<(rtdb_history::frame_header::FrameOpening, Bytes, Option<rtdb_history::frame_header::RestoredRecordOpening>)> {
            panic!("a reader does not seal")
        }

        async fn open(&self, _: Lsn, _: &rtdb_history::frame_header::FrameOpening, _: &[u8; 32], _: &[u8], _: &dyn rtdb_format::log_record::RecordFacts, _: commitment::OpeningPurpose) -> Result<Option<Bytes>> {
            self.opened.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err(self.record_refusal.clone().expect("unadmitted frame header passed verification"))
        }

        async fn open_restore_opening(
            &self, _: Lsn, _: &rtdb_history::frame_header::FrameOpening, _: &[u8; 32], _: &[u8],
            _: &dyn rtdb_format::log_record::RecordFacts,
        ) -> Result<Option<rtdb_history::frame_header::RestoredRecordOpening>> {
            Err(self.record_refusal.clone().expect("unadmitted frame header passed verification"))
        }

        async fn puncture(&self, _: Lsn, _: &rtdb_history::frame_header::FrameOpening, _: &[u8], _: &dyn rtdb_format::log_record::RecordFacts) -> Result<()> {
            panic!("a frame with uninstalled or malformed coordinates cannot be punctured")
        }

        async fn fault(&self, _: &SegmentRef, _: Lsn, _: BatchSeal) {
            self.faults.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn an_uninstalled_opaque_frame_refuses_only_after_the_seal_and_never_opens_or_punctures() {
        use logkeeper_contract::{PlainBatch, Signer, chain_base, plain_root};
        use rtdb_history::frame_header::FrameOpening;
        use std::sync::atomic::Ordering;

        let signer = Signer::from_seed(&[1; 32]);
        let at = Lsn(1);
        let segment = SegmentRef::new(crate::seal_pack::tests::test_genesis(&signer, at));
        let mut bytes = vec![10, 0x81];
        bytes.extend(segment.id.0.to_be_bytes());
        bytes.extend([7; 32]);
        bytes.push(0x28);
        let opening = FrameOpening { header: FrameHeader::decode(&bytes).unwrap(), record_leaf: [9; 32] };
        let commit = opening.commitment().unwrap();
        let root = plain_root(at, [commit].into_iter()).unwrap();
        let chain = chain_base(segment.id);
        let seal = BatchSeal::sign_batch(&signer, segment.id, at, Lsn(0), chain, chain, root, at);
        let batch = PlainBatch { seal, commits: vec![commit] };
        let stored = commitment::StoredFrame { opening, ciphertext: b"payload" }.encode().unwrap();
        let record = KeeperRecord::plain(stored, commit);
        let protection = Arc::new(ProbeProtection::default());
        let log = SegmentLog::new(Uuid::from_u128(7)).with_record_protection(protection.clone());

        assert_eq!(log.open_frame(at, &record, &segment, &batch).await, Err(SegmentLogError::Extension { at, kind: ExtensionKind::Frame }));
        assert_eq!(log.open_restore_opening(at, &record, &segment, &batch).await, Err(SegmentLogError::Extension { at, kind: ExtensionKind::Frame }));
        assert_eq!(log.puncture_frame(at, &record, &segment, &batch).await.unwrap_err().code,
            rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);
        assert_eq!(protection.faults.load(Ordering::Relaxed), 0);

        let mut bad_commit = record.clone();
        bad_commit.plain_commit[0] ^= 1;
        let mut bad_seal = batch;
        bad_seal.seal = BatchSeal::sign_batch(&Signer::from_seed(&[2; 32]), segment.id, at, Lsn(0), chain, chain, root, at);
        assert!(matches!(log.open_frame(at, &bad_commit, &segment, &bad_seal).await, Err(SegmentLogError::Equivocated { .. })));
        assert!(matches!(log.open_frame(at, &record, &segment, &bad_seal).await, Err(SegmentLogError::Equivocated { .. })));
        assert_eq!(protection.faults.load(Ordering::Relaxed), 2);

        let installed = Arc::new(ProbeProtection { rejects_contents: true, ..ProbeProtection::default() });
        let log = log.with_record_protection(installed.clone());
        let batch = PlainBatch { seal, commits: vec![commit] };
        assert!(matches!(log.open_frame(at, &record, &segment, &batch).await, Err(SegmentLogError::Equivocated { .. })));
        assert_eq!(installed.faults.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn an_uninstalled_record_refuses_after_the_seal_and_does_not_authorise_puncture() {
        use logkeeper_contract::{PlainBatch, Signer, chain_base, plain_root};
        use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameOpening};
        use std::sync::atomic::Ordering;

        let signer = Signer::from_seed(&[1; 32]);
        let at = Lsn(1);
        let segment = SegmentRef::new(crate::seal_pack::tests::test_genesis(&signer, at));
        let opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader {
                segment: segment.id, idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::default(), digest: [7; 32], commitment: None,
            }),
            record_leaf: [9; 32],
        };
        let commit = opening.commitment().unwrap();
        let root = plain_root(at, [commit].into_iter()).unwrap();
        let chain = chain_base(segment.id);
        let seal = BatchSeal::sign_batch(&signer, segment.id, at, Lsn(0), chain, chain, root, at);
        let batch = PlainBatch { seal, commits: vec![commit] };
        let stored = commitment::StoredFrame { opening, ciphertext: b"operation" }.encode().unwrap();
        let record = KeeperRecord::plain(stored, commit);
        let protection = Arc::new(ProbeProtection {
            record_refusal: Some(rtdb_format::log_record::extension_unsupported()), ..ProbeProtection::default()
        });
        let log = SegmentLog::new(Uuid::from_u128(7)).with_record_protection(protection.clone());

        let mut bad = record.clone();
        bad.plain_commit[0] ^= 1;
        assert!(matches!(log.open_frame(at, &bad, &segment, &batch).await, Err(SegmentLogError::Equivocated { .. })));
        assert_eq!(protection.opened.load(Ordering::Relaxed), 0);
        let expected = SegmentLogError::Extension { at, kind: ExtensionKind::Record };
        for _ in 0..2 {
            assert_eq!(log.open_frame(at, &record, &segment, &batch).await, Err(expected.clone()));
        }
        assert_eq!(protection.opened.load(Ordering::Relaxed), 2);
        assert_eq!(log.open_restore_opening(at, &record, &segment, &batch).await, Err(expected));
        assert_eq!(log.puncture_frame(at, &record, &segment, &batch).await.unwrap_err().code,
            rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
        assert_eq!(protection.faults.load(Ordering::Relaxed), 1);

        let installed = Arc::new(ProbeProtection {
            record_refusal: Some(Anomaly::from_code(Kind::Fault(FaultKind::PlainCommitment).code(), "Invalid placed record")),
            ..ProbeProtection::default()
        });
        let log = log.with_record_protection(installed.clone());
        assert!(matches!(log.open_frame(at, &record, &segment, &batch).await, Err(SegmentLogError::Equivocated { .. })));
        assert_eq!(installed.faults.load(Ordering::Relaxed), 1);
    }

    /// The structural part of [`logkeeper_contract::Appended::verify`] for unsigned test stamps: a quorum of distinct
    /// keepers at or above `end`, the exact chain at `end`, and the ceiling. Signatures, membership and links are
    /// Logkeeper's `tests/log/witness.rs` regression.
    struct Shape {
        quorum: usize,
        max_wall_us: Option<i64>,
    }

    impl Shape {
        const QUORUM: Self = Self { quorum: 2, max_wall_us: None };
    }

    impl Acknowledges for Shape {
        fn acknowledges(&self, ack: &logkeeper_contract::Appended) -> bool {
            let stamps = &ack.stamps;
            !stamps.stamps.is_empty() && stamps.keepers() == stamps.stamps.len() && stamps.keepers() >= self.quorum
                && stamps.stamps.iter().all(|stamp| stamp.accepted > ack.end || stamp.accepted == ack.end && stamp.chain == ack.chain)
                && self.max_wall_us.is_none_or(|ceiling| stamps.stamps.iter().all(|stamp| stamp.at_us <= ceiling))
        }
    }

    #[tokio::test]
    async fn split_append_polls_past_a_held_reply_but_folds_only_in_order() {
        use logkeeper_contract::{Appended, Pending};

        let (release, held) = tokio::sync::oneshot::channel();
        let (started, mut later) = tokio::sync::oneshot::channel();
        let appended = |end| Appended { end, chain: [7; 32], stamps: crate::signed_time::test_stamps(end, 10, 20), links: Vec::new() };
        let first = Pending::new(Lsn(1), Lsn(2), Box::pin(async move {
            held.await.unwrap();
            Ok(appended(Lsn(2)))
        }));
        let second = Pending::new(Lsn(3), Lsn(3), Box::pin(async move {
            started.send(()).unwrap();
            Ok(appended(Lsn(3)))
        }));
        let mut inflight = FuturesOrdered::new();
        inflight.push_back(delivery(Lsn(1), Lsn(2), first));
        inflight.push_back(delivery(Lsn(3), Lsn(3), second));
        let time = crate::WitnessedTime::new();
        let mut landed = Landed::default();
        {
            let drain = landed.drain(&Shape::QUORUM, &mut inflight);
            futures::pin_mut!(drain);
            assert!(futures::poll!(&mut drain).is_pending());
            assert_eq!(later.try_recv(), Ok(()));
            assert_eq!(time.latest(), None);
            release.send(()).unwrap();
            drain.await.unwrap();
        }
        assert_eq!(time.latest(), None);
        assert_eq!(landed.observe(&time, 1, logkeeper_contract::ClockBounds::DEFAULT, Ok(())).unwrap().0, Lsn(3));
        assert_eq!(time.unfolded(Lsn(4)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(2), Lsn(3)]);
    }

    #[tokio::test]
    async fn split_append_rejects_a_short_quorum_after_a_committed_prefix() {
        use logkeeper_contract::{Appended, Pending};

        let mut inflight = FuturesOrdered::new();
        for end in [Lsn(1), Lsn(2)] {
            let mut stamps = crate::signed_time::test_stamps(end, 10, 20);
            if end == Lsn(2) { stamps.stamps.truncate(1); }
            let pending = Pending::new(end, end, Box::pin(async move { Ok(Appended { end, chain: [7; 32], stamps, links: Vec::new() }) }));
            inflight.push_back(delivery(end, end, pending));
        }
        let time = crate::WitnessedTime::new();
        let mut landed = Landed::default();
        let result = landed.drain(&Shape::QUORUM, &mut inflight).await;
        assert_eq!(time.latest(), None);
        assert_eq!(landed.observe(&time, 1, logkeeper_contract::ClockBounds::DEFAULT, result),
            Err(AppendFailure::Unknown(SegmentLogError::Corrupted)));
        assert_eq!(time.unfolded(Lsn(3)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(1)]);
    }

    #[test]
    fn an_empty_or_over_ceiling_quorum_never_acknowledges() {
        for empty in [true, false] {
            let time = crate::WitnessedTime::new();
            let mut landed = Landed::default();
            let mut stamps = crate::signed_time::test_stamps(Lsn(1), 10, 20);
            if empty { stamps.stamps.clear(); }
            let ack = logkeeper_contract::Appended { end: Lsn(1), chain: [7; 32], stamps, links: Vec::new() };
            let result = landed.group(&Shape { max_wall_us: Some(19), ..Shape::QUORUM }, Lsn(1), Lsn(1), Ok(ack));
            assert_eq!(landed.observe(&time, 1, logkeeper_contract::ClockBounds::DEFAULT, result), Err(AppendFailure::Unknown(SegmentLogError::Corrupted)));
            assert_eq!(time.latest(), None);
        }
    }

    #[test]
    fn a_definite_refusal_after_a_committed_group_is_unknown_for_the_batch() {
        let time = crate::WitnessedTime::new();
        let refusal = || Err(WriteError::Definite(Refusal::Full));
        let mut empty = Landed::default();
        let failed = empty.group(&Shape::QUORUM, Lsn(1), Lsn(1), refusal());
        assert_eq!(empty.observe(&time, 1, logkeeper_contract::ClockBounds::DEFAULT, failed), Err(AppendFailure::Definite(SegmentLogError::Full)));
        assert_eq!(time.latest(), None);

        let mut split = Landed::default();
        let stamps = crate::signed_time::test_stamps(Lsn(1), 10, 20);
        split.group(&Shape::QUORUM, Lsn(1), Lsn(1), Ok(logkeeper_contract::Appended { end: Lsn(1), chain: [7; 32], stamps, links: Vec::new() })).unwrap();
        let failed = split.group(&Shape::QUORUM, Lsn(2), Lsn(2), refusal());
        assert_eq!(time.latest(), None);
        assert_eq!(split.observe(&time, 1, logkeeper_contract::ClockBounds::DEFAULT, failed), Err(AppendFailure::Unknown(SegmentLogError::Full)));
        assert_eq!(time.unfolded(Lsn(3)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_caught_up_tail_poll_holds_until_its_deadline_without_spinning() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (found, _) = tokio::sync::watch::channel(0u64);
        let reads = AtomicUsize::new(0);
        let start = tokio::time::Instant::now();
        let until = start + std::time::Duration::from_secs(1);
        poll_committed(&found, Lsn(4), until, || {
            reads.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Ok(Lsn(4)))
        }).await.unwrap();
        assert!(tokio::time::Instant::now() >= until);
        let reads = reads.load(Ordering::Relaxed);
        assert!((2..=10).contains(&reads), "a caught-up poll backs off between reads: {reads}");
        assert_eq!(*found.borrow(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn a_tail_poll_returns_once_a_record_follows_the_applied_position() {
        let (found, _) = tokio::sync::watch::channel(0u64);
        let mut committed = [Lsn(4), Lsn(4), Lsn(6)].into_iter();
        let until = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        poll_committed(&found, Lsn(4), until, || std::future::ready(Ok(committed.next().unwrap()))).await.unwrap();
        assert!(tokio::time::Instant::now() < until);
        assert_eq!(*found.borrow(), 6);
        assert!(committed.next().is_none());
    }

    #[test]
    fn record_scan_unchanged_tail_requires_the_same_head_floor_and_position() {
        let frame = Bytes::from_static(b"frame");
        let page = Page { floor: Lsn(2), head: Lsn(3), records: vec![(Lsn(3), frame.clone())] };
        assert_eq!(page.clone().unchanged_tail(Lsn(3), Lsn(2)), Some(frame));
        assert_eq!(page.clone().unchanged_tail(Lsn(2), Lsn(2)), None);
        assert_eq!(page.clone().unchanged_tail(Lsn(3), Lsn(1)), None);
        assert_eq!(page.clone().unchanged_tail(Lsn(4), Lsn(2)), None, "lower commit evidence certifies nothing and faults nothing");
        let wrong_position = Page { records: vec![(Lsn(2), Bytes::new())], ..page };
        assert_eq!(wrong_position.unchanged_tail(Lsn(3), Lsn(2)), None);
    }

    #[test]
    fn a_regressed_log_is_one_fault() {
        let shortened = log_head_regressed(Lsn(41), Lsn(50));
        assert_eq!(shortened.code.name, "rtdb/log-regressed");
        assert!(shortened.message.unwrap().contains("ends at 41"));
        let rewritten = log_record_regressed(Lsn(50));
        assert_eq!(rewritten.code.name, "rtdb/log-regressed");
        assert!(rewritten.message.unwrap().contains("position 50"));
    }

    #[test]
    fn compressed_log_record_requires_a_bounded_exact_expanded_length() {
        let record = vec![42; APPEND_BYTES];
        let mut frame = pack_record(&record).unwrap();
        assert_eq!(unpack_record(&frame).unwrap(), record);
        let start = COMPRESSED_RECORD_HEADER.len();
        frame[start..start + 4].copy_from_slice(&((MAX_DECODED_RECORD_BYTES + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code.name, "rtdb/log-record-compression");
        frame[start..start + 4].copy_from_slice(&((record.len() + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code.name, "rtdb/log-record-compression");
    }

    #[test]
    fn the_new_frame_refuses_the_previous_plaintext_entry() {
        let bytes = encode_entry(7, &[], b"record").unwrap();
        assert_eq!(unframe(&bytes).unwrap_err().code.name, "rtdb.log/record-opening");
    }

    #[test]
    fn an_entry_carries_its_writer_epoch_ahead_of_the_record() {
        let encoded = encode_entry(7, &[], b"record").unwrap();
        assert_eq!(decode_entry(&encoded).unwrap(), (7, Vec::new(), &b"record"[..]));
        assert!(decode_entry(&encoded[..7]).is_err());
    }

    #[test]
    fn an_entry_folds_intervals_without_writing_stamps_or_merging_append_groups() {
        use crate::signed_time::test_stamps;
        let bounds = logkeeper_contract::ClockBounds::DEFAULT;
        let witnessed = vec![
            crate::FoldedWitness::from_stamps_with_bounds(Lsn(3), &test_stamps(Lsn(3), 10_000_700, 10_001_000), 1, bounds),
            crate::FoldedWitness::from_stamps_with_bounds(Lsn(5), &test_stamps(Lsn(5), 10_001_100, 10_001_550), 1, bounds),
        ];
        assert_eq!(witnessed[0].safe_lower().as_micros(), 8_500_700);
        assert_eq!(witnessed[1].safe_lower().as_micros(), 8_501_100);
        let encoded = encode_entry(7, &witnessed, b"record").unwrap();
        assert_eq!(encoded.len() - b"record".len(), 16 + 2 * 24);
        assert_eq!(encode_entry(7, &witnessed[..1], b"").unwrap().len(), 40);
        assert_eq!(decode_entry(&encoded).unwrap(), (7, witnessed, &b"record"[..]));
        assert!(decode_entry(&encoded[..20]).is_err());
        let mut malformed = encoded;
        malformed[24..32].copy_from_slice(&20_000_000i64.to_be_bytes());
        assert!(decode_entry(&malformed).is_err());
        malformed[3] = 2;
        assert!(decode_entry(&malformed).is_err());
    }

    #[test]
    fn a_beacon_keeps_each_signed_round_and_certificate_once() {
        use logkeeper_contract::{
            CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, PositionState,
            SegmentHeader, SignedPosition, Zone,
        };
        use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, HeaderCommitment, IdleRound};
        use rtdb_value::timestamp::Timestamp;

        let identities = logkeeper_testkit::TestIdentities::new();
        let db = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool"), db: DbId(1) };
        let genesis = SegmentHeader {
            writer_binding: [5; 32],
            format: LOG_FORMAT, feed_key: FeedKey::for_database(db.db), db,
            writer: [1; 32], writer_node: NodeId(1), segment_key: [2; 32], base: Lsn(3),
            predecessor_digest: [3; 32], masking_base: Lsn(0), nonce: 1, last_allowed: Lsn(100),
            members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("az{id}")).unwrap() }).collect(),
        };
        let signers: Vec<_> = genesis.members[..2].iter().map(|member| identities.issue(member.keeper, member.zone.clone())).collect();
        let round = |segment: &SegmentHeader, through, accepted, nonce: Option<[u8; 32]>, lo| {
            let stamps = signers.iter().zip([lo, lo + 300]).map(|(signer, time)| {
                SignedPosition::sign(
                    signer,
                    segment.id(),
                    PositionState::Open,
                    accepted,
                    [7; 32],
                    time,
                    logkeeper_contract::ClockBounds::DEFAULT,
                    nonce.unwrap_or([0; 32]),
                )
                .unwrap()
            }).collect();
            IdleRound { through, stamps: Stamps { segment: segment.id(), nonce, stamps } }
        };
        let at = Lsn(9);
        let bounds = logkeeper_contract::ClockBounds::DEFAULT;
        let raw_lo = 10_001_000_i64;
        let widened_lo = raw_lo - i64::try_from(bounds.max_ahead_us).unwrap();
        let fresh = round(&genesis, at, Lsn(8), Some([8; 32]), raw_lo);
        let header = |idle_rounds, commitment| FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(), idle_rounds, time: ContinuingTime::Idle(Timestamp(widened_lo)),
            coordinates: FrameCoordinates::default(), digest: [9; 32], commitment,
        });
        let singleton = header(vec![fresh.clone()], None);
        let singleton_bytes = singleton.encode().unwrap();
        let mut prefix = vec![10, 0x41];
        prefix.extend(genesis.id().0.to_be_bytes());
        prefix.extend([9; 32]);
        prefix.push(1);
        prefix.extend(widened_lo.to_be_bytes());
        prefix.extend(logkeeper_contract::ClockBounds::EXACT.to_be_bytes());
        prefix.extend(0_u32.to_be_bytes());
        assert!(singleton_bytes.starts_with(&prefix));
        assert_eq!(singleton_bytes.len(), 638);
        assert_eq!(FrameHeader::decode(&singleton_bytes).unwrap(), singleton);

        let append = round(&genesis, Lsn(8), Lsn(8), None, raw_lo - 300);
        let same_segment = header(vec![append, fresh.clone()], None);
        let encoded = same_segment.encode().unwrap();
        assert_eq!(encoded.len(), 995);
        let opening = rtdb_history::frame_header::FrameOpening { header: same_segment.clone(), record_leaf: [0; 32] };
        let ciphertext = b"sealed bytes";
        let stored = commitment::StoredFrame { opening, ciphertext }.encode().unwrap();
        assert_eq!(stored.len() - ciphertext.len(), 1_043);
        assert_eq!(FrameHeader::decode(&encoded).unwrap(), same_segment);
        assert_eq!(same_segment.checked_idle_witness(&genesis, at, &identities), Some(Timestamp(widened_lo)));
        assert_eq!(
            same_segment.checked_idle_witness_bound(&genesis, at, &identities),
            logkeeper_contract::SafeLowerBound::from_widened(widened_lo, bounds),
        );
        for stamp in &fresh.stamps.stamps {
            let cert = &stamp.signature.chain()[0];
            assert_eq!(encoded.windows(cert.len()).filter(|bytes| *bytes == cert.as_slice()).count(), 1);
        }

        let prior = SegmentHeader { base: Lsn(1), nonce: 2, ..genesis.clone() };
        let old_round = round(&prior, Lsn(2), Lsn(2), None, raw_lo - 500);
        let tail = HeaderCommitment::idle_tail([(prior.id(), prior.clone())].into_iter().collect());
        let rolled = header(vec![old_round.clone(), fresh.clone()], tail.clone());
        let rolled_bytes = rolled.encode().unwrap();
        assert_eq!(rolled_bytes.len(), 1_304);
        assert_eq!(rolled_bytes.len(), encoded.len() + 4 + prior.bytes().len());
        let decoded = FrameHeader::decode(&rolled_bytes).unwrap();
        assert_eq!(decoded, rolled);
        assert_eq!(decoded.checked_idle_witness(&genesis, at, &identities), Some(Timestamp(widened_lo)));

        // An un-widened raw timestamp fails checked_idle_witness under signed DEFAULT bounds.
        let FrameHeader::Continuing(mut raw_unwidened) = singleton.clone() else { unreachable!() };
        raw_unwidened.time = ContinuingTime::Idle(Timestamp(raw_lo));
        assert_eq!(FrameHeader::Continuing(raw_unwidened).checked_idle_witness(&genesis, at, &identities), None);

        let mut corrupt = fresh.clone();
        corrupt.stamps.stamps[0].chain[0] ^= 1;
        assert_eq!(header(vec![old_round, corrupt], tail).checked_idle_witness(&genesis, at, &identities), None);
        let FrameHeader::Continuing(mut high) = singleton else { unreachable!() };
        high.time = ContinuingTime::Idle(Timestamp(widened_lo + 300));
        assert_eq!(FrameHeader::Continuing(high).checked_idle_witness(&genesis, at, &identities), None);
        let already_accepted = round(&genesis, at, at, Some([8; 32]), raw_lo);
        assert_eq!(header(vec![already_accepted], None).checked_idle_witness(&genesis, at, &identities), None);

        let plain = encode_entry(7, &[], b"record").unwrap();
        assert_eq!(plain.len() - b"record".len(), 16);
        let folded = unframe_frame_payload(&plain, &decoded).unwrap().witnessed;
        assert_eq!(folded.iter().map(|witness| witness.safe_lower().as_micros()).collect::<Vec<_>>(), vec![widened_lo]);
        assert_eq!(folded[0].durable_fact().widened_under(), bounds);
        let duplicate = encode_entry(7, &folded, b"record").unwrap();
        assert!(unframe_frame_payload(&duplicate, &decoded).is_err());
    }

    #[test]
    fn derive_idle_witness_handles_mixed_inverse_rollover_and_tampering() {
        use logkeeper_contract::{
            CellId, ClockBounds, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, PositionState,
            SegmentHeader, SignedPosition, Zone,
        };
        use rtdb_history::frame_header::{
            ContinuingHeader, ContinuingTime, FrameCoordinates, HeaderCommitment, IdleRound, derive_idle_witness,
        };
        use rtdb_value::timestamp::Timestamp;

        let identities = logkeeper_testkit::TestIdentities::new();
        let db = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool"), db: DbId(4) };
        let genesis = SegmentHeader {
            writer_binding: [5; 32],
            format: LOG_FORMAT,
            feed_key: FeedKey::for_database(db.db),
            db,
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: [2; 32],
            base: Lsn(5),
            predecessor_digest: [3; 32],
            masking_base: Lsn(0),
            nonce: 1,
            last_allowed: Lsn(100),
            members: (1..=3)
                .map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("az{id}")).unwrap() })
                .collect(),
        };
        let signers: Vec<_> = genesis
            .members
            .iter()
            .map(|member| identities.issue(member.keeper, member.zone.clone()))
            .collect();
        let make_round = |segment: &SegmentHeader,
                          through: Lsn,
                          accepted: Lsn,
                          nonce: Option<[u8; 32]>,
                          readings: &[(usize, i64, ClockBounds)]| {
            let stamps = readings
                .iter()
                .map(|&(idx, at_us, bounds)| {
                    SignedPosition::sign(
                        &signers[idx],
                        segment.id(),
                        PositionState::Open,
                        accepted,
                        [7; 32],
                        at_us,
                        bounds,
                        nonce.unwrap_or([0; 32]),
                    )
                    .unwrap()
                })
                .collect();
            IdleRound { through, stamps: Stamps { segment: segment.id(), nonce, stamps } }
        };

        let at = Lsn(12);
        let b_1_5s = ClockBounds::DEFAULT;
        let b_3s = ClockBounds::new(500_000, 3_000_000, 500).unwrap();
        let b_4s = ClockBounds::new(500_000, 4_000_000, 1_000).unwrap();
        let b_6s = ClockBounds::new(500_000, 6_000_000, 1_500).unwrap();

        // 1. Inverse bounds: keepers sign 3s while header floor is 500ms (< 3s):
        //    derive_idle_witness MUST NOT shrink below signed 3s; round-trip encode/decode preserves floor.
        let b_500ms = ClockBounds::new(500_000, 500_000, 500).unwrap();
        let raw = 50_000_000_i64;
        let fresh_3s = make_round(&genesis, at, Lsn(11), Some([9; 32]), &[(0, raw, b_3s), (1, raw + 100, b_3s)]);
        let derived_3s =
            derive_idle_witness(&genesis, None, std::slice::from_ref(&fresh_3s), at, &identities, b_500ms).unwrap();
        assert_eq!(derived_3s.as_micros(), raw - 3_000_000);
        assert_eq!(derived_3s.clock_bounds(), b_3s);
        let hdr_3s = FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(),
            idle_rounds: vec![fresh_3s.clone()],
            time: ContinuingTime::Idle(Timestamp(derived_3s.as_micros())),
            coordinates: FrameCoordinates::default(),
            digest: [4; 32],
            commitment: HeaderCommitment::idle(b_500ms, Default::default()),
        });
        assert_eq!(FrameHeader::decode(&hdr_3s.encode().unwrap()).unwrap(), hdr_3s);
        assert_eq!(hdr_3s.checked_idle_witness_bound(&genesis, at, &identities), Some(derived_3s));
        let plain = encode_entry(1, &[], b"beacon").unwrap();
        let folded = unframe_frame_payload(&plain, &hdr_3s).unwrap().witnessed;
        assert_eq!(folded[0].safe_lower().as_micros(), raw - 3_000_000);
        assert_eq!(folded[0].durable_fact().widened_under(), b_3s);

        // 1b. Configured 3s floor vs signed 1.5s: floor widens conservatively and round-trips cleanly.
        let fresh_1_5s = make_round(&genesis, at, Lsn(11), Some([12; 32]), &[(0, raw, b_1_5s), (1, raw + 100, b_1_5s)]);
        let derived_floor_3s =
            derive_idle_witness(&genesis, None, std::slice::from_ref(&fresh_1_5s), at, &identities, b_3s).unwrap();
        assert_eq!(derived_floor_3s.as_micros(), raw - 3_000_000);
        assert_eq!(derived_floor_3s.clock_bounds(), b_3s);
        let hdr_floor_3s = FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(),
            idle_rounds: vec![fresh_1_5s.clone()],
            time: ContinuingTime::Idle(Timestamp(derived_floor_3s.as_micros())),
            coordinates: FrameCoordinates::default(),
            digest: [5; 32],
            commitment: HeaderCommitment::idle(b_3s, Default::default()),
        });
        let decoded_floor_3s = FrameHeader::decode(&hdr_floor_3s.encode().unwrap()).unwrap();
        assert_eq!(decoded_floor_3s, hdr_floor_3s);
        assert_eq!(decoded_floor_3s.idle_floor(), Some(b_3s));
        assert_eq!(decoded_floor_3s.checked_idle_witness_bound(&genesis, at, &identities), Some(derived_floor_3s));
        let folded_floor_3s = unframe_frame_payload(&plain, &decoded_floor_3s).unwrap().witnessed;
        assert_eq!(folded_floor_3s[0].safe_lower().as_micros(), raw - 3_000_000);
        assert_eq!(folded_floor_3s[0].durable_fact().widened_under(), b_3s);

        // 2. Strict equality tampering: +/- 1 us, tampered signed ClockBounds, shrinking below signed,
        //    or mutating header floor without matching time MUST fail.
        for delta in [-1_i64, 1_i64, 1_500_000_i64, 2_500_000_i64] {
            let FrameHeader::Continuing(mut bad) = hdr_3s.clone() else { unreachable!() };
            bad.time = ContinuingTime::Idle(Timestamp(derived_3s.as_micros() + delta));
            assert_eq!(FrameHeader::Continuing(bad).checked_idle_witness(&genesis, at, &identities), None);
        }
        let FrameHeader::Continuing(mut mutated_floor) = hdr_floor_3s else { unreachable!() };
        mutated_floor.commitment = HeaderCommitment::idle(b_1_5s, Default::default());
        assert_eq!(FrameHeader::Continuing(mutated_floor).checked_idle_witness(&genesis, at, &identities), None);
        let mut tampered_bounds = fresh_3s.clone();
        tampered_bounds.stamps.stamps[0].clock_bounds = b_1_5s;
        assert_eq!(
            derive_idle_witness(&genesis, None, std::slice::from_ref(&tampered_bounds), at, &identities, ClockBounds::EXACT),
            None,
        );

        // 3. Mixed keeper bounds across a 3-keeper quorum (f = 1):
        //    k0: (raw + 1.5s, 1.5s) -> raw; k1: (raw + 3s, 4s) -> raw - 1s; k2 (faulty): (raw + 50s, 1.5s) -> raw + 48.5s.
        //    sorted_lo = [raw - 1s, raw, raw + 48.5s]; index n - 1 - f = 1 -> raw, union = b_4s.
        let mixed_fresh = make_round(
            &genesis,
            at,
            Lsn(11),
            Some([10; 32]),
            &[(0, raw + 1_500_000, b_1_5s), (1, raw + 3_000_000, b_4s), (2, raw + 50_000_000, b_1_5s)],
        );
        let derived_mixed =
            derive_idle_witness(&genesis, None, std::slice::from_ref(&mixed_fresh), at, &identities, ClockBounds::EXACT).unwrap();
        assert_eq!(derived_mixed.as_micros(), raw);
        assert_eq!(derived_mixed.clock_bounds(), b_4s);

        // 4. Rolled-over predecessor tail with wider signed bounds (6s) and higher widened lower bound
        //    than the fresh round: derive_idle_witness takes max lower and unions 6s provenance.
        let prior = SegmentHeader { base: Lsn(1), nonce: 2, ..genesis.clone() };
        let prior_raw = raw + 8_000_000;
        let prior_append = make_round(
            &prior,
            Lsn(4),
            Lsn(4),
            None,
            &[(0, prior_raw, b_6s), (1, prior_raw + 500, b_6s)],
        );
        let fresh_lower = make_round(
            &genesis,
            at,
            Lsn(11),
            Some([11; 32]),
            &[(0, raw + 1_500_000, b_1_5s), (1, raw + 1_500_500, b_1_5s)],
        );
        let tail_map: std::collections::BTreeMap<_, _> = [(prior.id(), prior.clone())].into_iter().collect();
        let rolled_rounds = vec![prior_append.clone(), fresh_lower.clone()];
        let derived_rolled =
            derive_idle_witness(&genesis, Some(&tail_map), &rolled_rounds, at, &identities, b_3s).unwrap();
        assert_eq!(derived_rolled.as_micros(), prior_raw - 6_000_000);
        assert_eq!(derived_rolled.clock_bounds(), b_6s);
        let rolled_hdr = FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(),
            idle_rounds: rolled_rounds,
            time: ContinuingTime::Idle(Timestamp(derived_rolled.as_micros())),
            coordinates: FrameCoordinates::default(),
            digest: [6; 32],
            commitment: HeaderCommitment::idle(b_3s, tail_map.clone()),
        });
        assert_eq!(FrameHeader::decode(&rolled_hdr.encode().unwrap()).unwrap(), rolled_hdr);
        assert_eq!(rolled_hdr.checked_idle_witness_bound(&genesis, at, &identities), Some(derived_rolled));
        let folded_rolled = unframe_frame_payload(&plain, &rolled_hdr).unwrap().witnessed;
        assert_eq!(folded_rolled[0].safe_lower().as_micros(), prior_raw - 6_000_000);
        assert_eq!(folded_rolled[0].durable_fact().widened_under(), b_6s);

        // 5. Extra unused tail entry, non-monotonic append rounds, and invalid floor MUST be rejected.
        let extra = SegmentHeader { base: Lsn(2), nonce: 3, ..genesis.clone() };
        let mut bloated_tail = tail_map;
        bloated_tail.insert(extra.id(), extra);
        assert_eq!(
            derive_idle_witness(
                &genesis,
                Some(&bloated_tail),
                &[prior_append.clone(), fresh_lower.clone()],
                at,
                &identities,
                ClockBounds::EXACT,
            ),
            None,
        );
        assert_eq!(
            derive_idle_witness(
                &genesis,
                Some(&[(prior.id(), prior)].into_iter().collect()),
                &[prior_append.clone(), prior_append, fresh_lower.clone()],
                at,
                &identities,
                ClockBounds::EXACT,
            ),
            None,
        );
        assert_eq!(
            derive_idle_witness(
                &genesis,
                None,
                &[fresh_lower],
                at,
                &identities,
                ClockBounds { max_behind_us: 0, max_ahead_us: 0, max_rate_ppm: 1_000_000 },
            ),
            None,
        );
    }

    struct PassthroughProtection;

    #[async_trait::async_trait]
    impl commitment::RecordProtection for PassthroughProtection {
        async fn seal(
            &self,
            _: Lsn,
            _: rtdb_history::frame_header::FrameAddress,
            header: commitment::SealHeader<'_>,
            plain: &[u8],
        ) -> Result<(
            rtdb_history::frame_header::FrameOpening,
            Bytes,
            Option<rtdb_history::frame_header::RestoredRecordOpening>,
        )> {
            let commitment::SealHeader::Continuing(encode) = header else {
                panic!("PassthroughProtection only seals continuing frames");
            };
            let header = encode([0; 32])?;
            Ok((
                rtdb_history::frame_header::FrameOpening { header, record_leaf: [0; 32] },
                Bytes::copy_from_slice(plain),
                None,
            ))
        }

        async fn open(
            &self,
            _: Lsn,
            _: &rtdb_history::frame_header::FrameOpening,
            _: &[u8; 32],
            sealed: &[u8],
            _: &dyn rtdb_format::log_record::RecordFacts,
            _: commitment::OpeningPurpose,
        ) -> Result<Option<Bytes>> {
            Ok(Some(Bytes::copy_from_slice(sealed)))
        }

        async fn open_restore_opening(
            &self,
            _: Lsn,
            _: &rtdb_history::frame_header::FrameOpening,
            _: &[u8; 32],
            _: &[u8],
            _: &dyn rtdb_format::log_record::RecordFacts,
        ) -> Result<Option<rtdb_history::frame_header::RestoredRecordOpening>> {
            Ok(None)
        }

        async fn puncture(
            &self,
            _: Lsn,
            _: &rtdb_history::frame_header::FrameOpening,
            _: &[u8],
            _: &dyn rtdb_format::log_record::RecordFacts,
        ) -> Result<()> {
            Ok(())
        }

        async fn fault(&self, _: &SegmentRef, _: Lsn, _: BatchSeal) {}
    }

    #[tokio::test]
    async fn idle_beacon_seal_reopen_and_offline_verify_agree_across_config_and_observed_bounds() {
        use logkeeper_contract::{CellId, ClockBounds, Next, NodeId, NoRoots, Scope, Sealed};
        use logkeeper_testkit::{FaultLog, MemoryLog};
        use rtdb_value::timestamp::Timestamp;
        use std::time::Duration;

        let db = Uuid::from_u128(904);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|p| p.into_inner()).identities();
        let scope = Scope { cell: CellId::new("test").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let t1 = 100_000_000_i64;
        {
            let mut w = world.lock().unwrap();
            w.silence([1; 32]);
            w.silence([2; 32]);
            w.set_time(t1);
            w.set_clock_bounds(ClockBounds::DEFAULT); // keepers sign 1.5s ahead
        }

        // 1. Configured 3s vs signed 1.5s (F14-1 core pair):
        //    live sample, sealed Beacon, reopen, and offline certificate check all agree on
        //    conservative (raw - 3s) via the authenticated durable widening floor.
        let configured_3s = ClockBounds::new(500_000, 3_000_000, 500).unwrap();
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots),
        );
        let db_log = crate::PoolLog::over(
            Arc::new(FaultLog::new(inner)),
            world.lock().unwrap().segment_keys(),
            verifier.clone(),
            crate::CellLimits::TEST_DEFAULT.with_clock_bounds(configured_3s),
            scope.clone(),
        ).database(db);
        let cold = db_log.heads.birth(
            &db_log.db,
            logkeeper_contract::Birth::empty(db_log.db.db, Bytes::from_static(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: first, writer: w1 } = db_log.heads.seal(
            logkeeper_contract::SealEnvelope::new(&db_log.db, cold.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s1 = first.value.segment().unwrap();
        let epoch = crate::WriterEpoch(first.version.0);
        let seat1 = SeatedLog {
            log: db_log.clone(),
            writer: Arc::new(crate::seat::Seat::new(w1, Vec::new(), std::time::Instant::now)),
            epoch,
            witnessed: Arc::new(crate::WitnessedTime::new()),
        };
        let log = SegmentLog::new(db)
            .with_record_protection(Arc::new(PassthroughProtection))
            .seated(seat1.clone());

        let sample = log.sample_idle_time().await.unwrap();
        assert_eq!(sample.lower(), Timestamp(t1 - 3_000_000));
        let framed = log
            .frame_idle_beacon(Lsn(1), FrameCoordinates::default(), epoch, b"beacon-1", sample)
            .await
            .unwrap();
        let stored = commitment::StoredFrame::decode(&framed.record.bytes).unwrap();
        assert_eq!(stored.opening.header.idle_witness(), Some(Timestamp(t1 - 3_000_000)));
        assert_eq!(stored.opening.header.idle_floor(), Some(configured_3s));
        assert_eq!(
            stored.opening.header.checked_idle_witness(&s1.genesis.header(), Lsn(1), verifier.as_ref()),
            Some(Timestamp(t1 - 3_000_000)),
        );
        assert_eq!(framed.witnessed[0].safe_lower().as_micros(), t1 - 3_000_000);
        assert_eq!(framed.witnessed[0].durable_fact().widened_under(), configured_3s);
        log.append(vec![(Lsn(1), framed.record)]).await.unwrap();

        // 2. Changed observed maxima (observed rises to 5s, then keepers return to 1.5s):
        //    reopening Lsn(1) still verifies at its recorded 3s floor, while Lsn(2) stays
        //    conservative at the observed 5s floor and agrees with offline verification.
        let signed_5s = ClockBounds::new(500_000, 5_000_000, 500).unwrap();
        let t2 = 120_000_000_i64;
        {
            let mut w = world.lock().unwrap();
            w.set_time(t2);
            w.set_clock_bounds(signed_5s);
        }
        let sample_5s = log.sample_idle_time().await.unwrap();
        assert_eq!(sample_5s.lower(), Timestamp(t2 - 5_000_000));
        assert_eq!(db_log.clock_bounds().max_ahead_us, 5_000_000);
        let page1 = log.page(Lsn(1), 16, commitment::OpeningPurpose::Read).await.unwrap();
        assert_eq!(page1.records.len(), 1);
        let unframed1 = unframe(&page1.records[0].1).unwrap();
        assert_eq!(unframed1.witnessed[0].safe_lower().as_micros(), t1 - 3_000_000);
        assert_eq!(unframed1.witnessed[0].durable_fact().widened_under(), configured_3s);

        let t3 = 140_000_000_i64;
        {
            let mut w = world.lock().unwrap();
            w.set_time(t3);
            w.set_clock_bounds(ClockBounds::DEFAULT);
        }
        let sample_after_obs = log.sample_idle_time().await.unwrap();
        assert_eq!(sample_after_obs.lower(), Timestamp(t3 - 5_000_000));
        let framed2 = log
            .frame_idle_beacon(Lsn(2), FrameCoordinates::default(), epoch, b"beacon-2", sample_after_obs)
            .await
            .unwrap();
        let stored2 = commitment::StoredFrame::decode(&framed2.record.bytes).unwrap();
        assert_eq!(stored2.opening.header.idle_floor(), Some(signed_5s));
        assert_eq!(
            stored2.opening.header.checked_idle_witness(&s1.genesis.header(), Lsn(2), verifier.as_ref()),
            Some(Timestamp(t3 - 5_000_000)),
        );
        assert_eq!(framed2.witnessed[0].durable_fact().widened_under(), signed_5s);
        log.append(vec![(Lsn(2), framed2.record)]).await.unwrap();

        // 3. Cut/reopen on a fresh process with narrower deployment config (500ms, observed = None)
        //    AND inverse bounds (configured 500ms vs signed 4s on a rolled successor segment):
        //    both historical Lsn(1..=2) Beacons reopen cleanly (C05-1 closed) with their original
        //    3s and 5s bounds preserved, and the new segment widens by signed 4s.
        let inner_reopen = MemoryLog::handle(
            &world, [2; 32], NodeId(2), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots),
        );
        let configured_500ms = ClockBounds::new(500_000, 500_000, 500).unwrap();
        let db_log_reopen = crate::PoolLog::over(
            Arc::new(FaultLog::new(inner_reopen)),
            world.lock().unwrap().segment_keys(),
            verifier.clone(),
            crate::CellLimits::TEST_DEFAULT.with_clock_bounds(configured_500ms),
            scope.clone(),
        ).database(db);
        let Sealed::Hot { head: second, writer: w2 } = db_log_reopen.heads.seal(
            logkeeper_contract::SealEnvelope::new(&db_log_reopen.db, first.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s2 = second.value.segment().unwrap();
        let epoch2 = crate::WriterEpoch(second.version.0);
        let log_reopen = SegmentLog::new(db)
            .with_record_protection(Arc::new(PassthroughProtection))
            .seated(SeatedLog {
                log: db_log_reopen.clone(),
                writer: Arc::new(crate::seat::Seat::new(w2, vec![s1.clone()], std::time::Instant::now)),
                epoch: epoch2,
                witnessed: Arc::new(crate::WitnessedTime::new()),
            });
        let reopened_tail = log_reopen.page(Lsn(1), 16, commitment::OpeningPurpose::Read).await.unwrap();
        assert_eq!(reopened_tail.records.len(), 2);
        assert_eq!(unframe(&reopened_tail.records[0].1).unwrap().witnessed[0].safe_lower().as_micros(), t1 - 3_000_000);
        assert_eq!(unframe(&reopened_tail.records[1].1).unwrap().witnessed[0].safe_lower().as_micros(), t3 - 5_000_000);

        let signed_4s = ClockBounds::new(500_000, 4_000_000, 500).unwrap();
        let t4 = 160_000_000_i64;
        {
            let mut w = world.lock().unwrap();
            w.set_time(t4);
            w.set_clock_bounds(signed_4s);
        }
        let inverse_sample = log_reopen.sample_idle_time().await.unwrap();
        assert_eq!(inverse_sample.lower(), Timestamp(t4 - 4_000_000));
        assert_eq!(db_log_reopen.clock_bounds().max_ahead_us, 4_000_000);
        let framed3 = log_reopen
            .frame_idle_beacon(s2.genesis.base, FrameCoordinates::default(), epoch2, b"beacon-3", inverse_sample)
            .await
            .unwrap();
        let stored3 = commitment::StoredFrame::decode(&framed3.record.bytes).unwrap();
        assert_eq!(
            stored3.opening.header.checked_idle_witness(&s2.genesis.header(), s2.genesis.base, verifier.as_ref()),
            Some(Timestamp(t4 - 4_000_000)),
        );
        assert_eq!(framed3.witnessed[0].durable_fact().widened_under(), signed_4s);

        // 4. Tight signed-bounds cluster disagreement is NOT masked by a wider local config:
        //    keepers sign 1.5s ahead / 500ms behind (2s band), node has 10s config, and keeper skew
        //    exceeds the 2s signed band across all subsets of size n - f.
        let inner_wide = MemoryLog::handle(
            &world, [3; 32], NodeId(3), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots),
        );
        let configured_10s = ClockBounds::new(10_000_000, 10_000_000, 500).unwrap();
        let db_log_wide = crate::PoolLog::over(
            Arc::new(FaultLog::new(inner_wide)),
            world.lock().unwrap().segment_keys(),
            verifier,
            crate::CellLimits::TEST_DEFAULT.with_clock_bounds(configured_10s),
            scope,
        ).database(db);
        let Sealed::Hot { head: third, writer: w3 } = db_log_wide.heads.seal(
            logkeeper_contract::SealEnvelope::new(&db_log_wide.db, second.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s3 = third.value.segment().unwrap();
        let members = s3.genesis.header().members;
        {
            let mut w = world.lock().unwrap();
            w.set_time(180_000_000);
            w.set_clock_bounds(ClockBounds::DEFAULT);
            // Spread 3 keepers by 3s each (0, +3s, +6s): every 2-of-3 subset has spread >= 3s > 2s signed band.
            w.skew(members[0].keeper, 0);
            w.skew(members[1].keeper, 3_000_000);
            w.skew(members[2].keeper, 6_000_000);
        }
        let log_wide = SegmentLog::new(db)
            .with_record_protection(Arc::new(PassthroughProtection))
            .seated(SeatedLog {
                log: db_log_wide,
                writer: Arc::new(crate::seat::Seat::new(w3, vec![s1, s2], std::time::Instant::now)),
                epoch: crate::WriterEpoch(third.version.0),
                witnessed: Arc::new(crate::WitnessedTime::new()),
            });
        assert!(log_wide.sample_idle_time().await.is_err());
    }

    #[tokio::test]
    async fn page_rejects_not_found_and_active_puncture_without_guessing_trimmed() {
        use logkeeper_contract::{CellId, Next, NodeId, NoRoots, Scope, Sealed};
        use logkeeper_testkit::{FaultLog, LogCall, MemoryLog};
        use std::time::Duration;

        let db = Uuid::from_u128(901);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = Scope { cell: CellId::new("test").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots),
        );
        let faults = Arc::new(FaultLog::new(inner));
        let db_log = crate::PoolLog::over(
            Arc::clone(&faults), world.lock().unwrap().segment_keys(), verifier, crate::CellLimits::TEST_DEFAULT, scope,
        ).database(db);

        let cold = db_log.heads.birth(
            &db_log.db, logkeeper_contract::Birth::empty(db_log.db.db, Bytes::from_static(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: first, writer: w1 } = db_log.heads.seal(
            logkeeper_contract::SealEnvelope::new(&db_log.db, cold.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s1 = first.value.segment().unwrap();
        w1.send(Lsn(1), vec![logkeeper_contract::Record::plain(Bytes::from_static(b"r1"), [0; 32])])
            .unwrap().await.unwrap();
        let Sealed::Hot { head: second, writer: w2 } = db_log.heads.seal(
            logkeeper_contract::SealEnvelope::new(&db_log.db, first.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s2 = second.value.segment().unwrap();
        assert_eq!(s2.genesis.base, Lsn(2));

        let log = SegmentLog::new(db).seated(SeatedLog {
            log: db_log,
            writer: Arc::new(crate::seat::Seat::new(w2, vec![s1], std::time::Instant::now)),
            epoch: crate::WriterEpoch(second.version.0),
            witnessed: Arc::new(crate::WitnessedTime::new()),
        });

        // Missing keeper history on fenced tail segment s1 MUST return NotFound, never Trimmed.
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::NotFound));
        assert_eq!(
            log.page(Lsn(1), 16, commitment::OpeningPurpose::Read).await,
            Err(SegmentLogError::NotFound)
        );

        // Punctured active segment s2 (newer == 0) MUST return Unavailable, never Trimmed { base: from + 1 }.
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            log.page(Lsn(2), 16, commitment::OpeningPurpose::Read).await,
            Err(SegmentLogError::Unavailable)
        );

        // Punctured fenced tail segment s1 (newer > 0) advances to its successor's base (Lsn(2)), not from + 1.
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            log.page(Lsn(1), 16, commitment::OpeningPurpose::Read).await,
            Err(SegmentLogError::Trimmed { base: Lsn(2) })
        );

        // A non-advancing Trimmed { base <= from } is rejected as Corrupted.
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Trimmed { base: Lsn(1) }));
        assert_eq!(
            log.page(Lsn(1), 16, commitment::OpeningPurpose::Read).await,
            Err(SegmentLogError::Corrupted)
        );

        // Concurrent trim past the requested open end (`floor > end`) returns HISTORY_WINDOW instead of an empty prefix (C15-10).
        faults.inject(LogCall::Read, logkeeper_contract::WriteError::Definite(Refusal::Trimmed { base: Lsn(3) }));
        let trimmed = log.read_retained_prefix(Lsn(1), |_, _| Ok(())).await.unwrap_err();
        assert_eq!(trimmed.code, crate::errors::HISTORY_WINDOW);
    }
}

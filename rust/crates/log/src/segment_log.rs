//! The database's log: the segments of its log a writer's seat names (SPEC r4 §2).
//! Authority over the log is the segment the writer's own head CAS installed; a seal fences the segment's appends and
//! drops, so nothing here checks it again.
//! Records go to the log as plaintext: the log client seals each under its segment's key (IDEAL §0.1).

use std::sync::Arc;

use std::{fmt, future::Future};

use bytes::Bytes;
use logkeeper_contract::{
    BatchSeal, Fresh, Lsn, Record as KeeperRecord, Refusal, SegmentRef, TimeWitness, Unknown, UnknownCause, WriteError,
};
use rtdb_value::{coord::WriterEpoch, error::{Anomaly, AnomalyCategory, Result}};
use uuid::Uuid;

/// Wakes a waiter when its database applies a new log position, or when the log holds an entry the database has not applied, such as one another writer appended.
/// It never holds the database, so the waiter reads afresh after each wake.
#[derive(Clone)]
pub struct AppliedWatch {
    applied: tokio::sync::watch::Receiver<u64>,
    db_log: SegmentLog,
}

impl AppliedWatch {
    pub fn position(&self) -> u64 { *self.applied.borrow() }

    /// Marks the database's current applied position seen.
    pub fn mark_seen(&mut self) {
        let _ = self.applied.borrow_and_update();
    }

    /// Returns at `until`, or once the database applies a position not marked seen, or once the log holds an entry past the database's applied position.
    pub async fn changed(&mut self, until: tokio::time::Instant) -> Result<()> {
        let applied = Lsn(*self.applied.borrow());
        tokio::select! {
            changed = self.applied.changed() => changed.map_err(|_| Anomaly::new(
                AnomalyCategory::Unavailable, "rtdb/database-closed", "The database closed",
            )),
            held = self.db_log.wait_after(applied, until) => held,
            _ = tokio::time::sleep_until(until) => Ok(()),
        }
    }

    /// Waits until this database applies a local log position not yet marked seen,
    /// without starting a log long poll.
    pub async fn local_changed(&mut self) -> Result<()> {
        self.applied.changed().await.map_err(|_| Anomaly::new(
            AnomalyCategory::Unavailable, "rtdb/database-closed", "The database closed",
        ))
    }

    /// Waits until this database's applied position reaches at least `target`.
    pub async fn wait_local_at_least(&mut self, target: u64) -> Result<()> {
        self.applied
            .wait_for(|&applied| applied >= target)
            .await
            .map(|_| ())
            .map_err(|_| Anomaly::new(
                AnomalyCategory::Unavailable, "rtdb/database-closed", "The database closed",
            ))
    }
}

pub type SegmentLogResult<T> = std::result::Result<T, SegmentLogError>;

/// A committed slice of a database's history.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Page {
    /// The first position the history still holds.
    floor: Lsn,
    /// The highest position known committed when the page was read.
    head: Lsn,
    records: Vec<(Lsn, Bytes)>,
}

impl Page {
    fn unchanged_tail(mut self, at: Lsn, floor: Lsn) -> Result<Option<Bytes>> {
        if self.head < at {
            return Err(log_head_regressed(self.head, at));
        }
        if self.head != at || self.floor != floor || self.records.len() != 1 {
            return Ok(None);
        }
        Ok(self.records.pop().filter(|(position, _)| *position == at).map(|(_, bytes)| bytes))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentLogError {
    /// A successor writes the history.
    Fenced,
    /// Definite: the segment reached its lifetime and nothing of the batch was appended. The writer rolls onto a fresh
    /// segment before it appends again, and is never withdrawn.
    Expired,
    Conflict { head: Lsn },
    /// Below what the log retains: the first readable position is `base`.
    Trimmed { base: Lsn },
    TooLarge { max: usize },
    Full,
    /// Definite: nothing was accepted.
    Unauthorized,
    NotFound,
    Ended { size: Lsn, split: bool },
    /// A mutation may have taken effect.
    Unavailable,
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
pub use retained::Retained;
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
    fork_birth: Option<(crate::frame_header::ForkBirthCut, Option<Bytes>)>,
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

    pub fn has_head_lease(&self) -> Option<std::time::Instant> {
        self.writer.has_head_lease(self.log.limits?.quiet_ms)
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

/// One framed log entry carrying its decoded record.
pub struct Entry<R> {
    pub epoch: WriterEpoch,
    pub record: R,
    pub fork_filter_digest: Option<[u8; 32]>,
    /// The interval the keepers witnessed at an earlier append, folded into this entry's signed header: read on
    /// decode, and set on encode to what the seat folded.
    pub witnessed: Vec<crate::FoldedWitness>,
    /// Where the frame sits on the version line, which its signed header carries: read on decode, and set on encode
    /// from the writer's stream map (SHARD-v1 §11 F2).
    pub coordinates: crate::frame_header::FrameCoordinates,
}

/// An entry as the log holds it: the writer epoch, the witnesses folded into its signed header, and the writer's record,
/// which the log carries as bytes the writer band encodes.
#[derive(Debug, PartialEq, Eq)]
pub struct PreparedFrame {
    pub record: KeeperRecord,
    pub accepted: Bytes,
    pub digest: [u8; 32],
    pub witnessed: Vec<crate::FoldedWitness>,
    pub fork_filter_digest: Option<[u8; 32]>,
    pub restore_opening: Option<crate::frame_header::RestoredRecordOpening>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Framed {
    pub epoch: WriterEpoch,
    pub witnessed: Vec<crate::FoldedWitness>,
    pub record: Vec<u8>,
}

impl SegmentLog {
    pub fn new(database: Uuid) -> Self {
        Self { database, tail: Arc::default(), seat: None, protection: None, fork_birth: None }
    }

    pub fn with_record_protection(self, protection: Arc<dyn commitment::RecordProtection>) -> Self {
        Self { protection: Some(protection), ..self }
    }

    /// The protection this log seals and opens its frames under: what a stage-2 shard's own database seals its frames
    /// under too, its keyring units named by the database and the stream (SHARD-v1 §3 step 4, §9 stage 2).
    pub fn protection(&self) -> Option<Arc<dyn commitment::RecordProtection>> { self.protection.clone() }

    pub fn set_fork_birth(&mut self, cut: crate::frame_header::ForkBirthCut, sealed_filter: Option<Bytes>) {
        self.fork_birth = Some((cut, sealed_filter));
    }

    pub fn fork_birth(&self) -> Option<crate::frame_header::ForkBirthCut> {
        self.fork_birth.as_ref().map(|(cut, _)| *cut)
    }

    /// The number this log is traced and acknowledged under: its database id.
    pub fn number(&self) -> u128 {
        self.database.as_u128()
    }

    /// This log with its appends going to `seat`'s segment.
    pub fn seated(&self, seat: SeatedLog) -> Self {
        Self { seat: Some(seat), ..self.clone() }
    }

    pub fn seat(&self) -> Option<&SeatedLog> { self.seat.as_ref() }

    /// The seat a page, an append or a drop goes through: a database with none reads only what storage holds.
    fn seated_on(&self) -> SegmentLogResult<&SeatedLog> {
        self.seat.as_ref().ok_or(SegmentLogError::Unavailable)
    }

    /// The cell's limits the seat's log names: none without a seat, or on a log given none.
    fn log_limits(&self) -> Option<crate::LogLimits> {
        self.seat.as_ref().and_then(|seat| seat.log.limits)
    }

    /// How long a silent writer may go on acting before another node's fence is admitted: the cell's `q`, or 0 when
    /// the log names no limits.
    pub fn quiet_micros(&self) -> u64 {
        self.log_limits().map_or(0, |limits| limits.quiet_ms.saturating_mul(1000))
    }

    /// The largest record the log names for funded envelopes to fit under.
    pub fn max_record_bytes(&self) -> Option<usize> {
        self.log_limits().and_then(|limits| usize::try_from(limits.max_record_bytes).ok())
    }

    /// The retained bytes the log lets one database hold.
    pub fn quota_bytes(&self) -> Option<u64> {
        self.log_limits().map(|limits| limits.quota_bytes)
    }

    /// The application log a timed Store append is checked against.
    pub fn db_log(&self) -> Option<crate::LogId> {
        self.log_limits().map(|limits| limits.db_log)
    }

    /// The cell's limits a funded write, a timed Store append or a key rotation is decided under. Each must be set:
    /// none runs without a record cap, a quota, the writer silence `q` and the application log.
    pub fn cell_limits(&self) -> Result<CellLimits> {
        match (self.max_record_bytes(), self.quota_bytes(), self.db_log(), self.quiet_micros()) {
            (Some(max_record_bytes), Some(quota_bytes), Some(db_log), quiet_micros) if quiet_micros > 0 => {
                Ok(CellLimits { max_record_bytes, quota_bytes, quiet_micros, db_log })
            }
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
        let page = match self.page(at, PAGE_SIZE).await {
            Ok(page) => page,
            Err(SegmentLogError::Trimmed { .. }) => return Ok(None),
            Err(error) => return Err(segment_log_error(error)),
        };
        page.unchanged_tail(at, floor)
    }

    async fn page(&self, from: Lsn, limit: usize) -> SegmentLogResult<Page> {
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
                // Dropped under a checkpoint through its end.
                Err(Refusal::NotFound) if newer > 0 => {
                    return Err(SegmentLogError::Trimmed { base: segments[newer - 1].genesis.base });
                }
                // Its segment key went with a drop, so it is below a checkpoint's root: a reader falls back to that root.
                Err(Refusal::Punctured) => {
                    return Err(SegmentLogError::Trimmed { base: Lsn(from.0.saturating_add(1)) });
                }
                // Trimmed under a covering checkpoint: the keepers retain the segment from `base`.
                Err(Refusal::Trimmed { base }) => return Err(SegmentLogError::Trimmed { base }),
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
                let Some(bytes) = self.open_frame(at, &record, segment, batch).await? else {
                    if records.is_empty() { return Err(SegmentLogError::Trimmed { base: Lsn(at.0.saturating_add(1)) }); }
                    break;
                };
                records.push((at, bytes));
            }
            return Ok(Page { floor, head: page.committed, records });
        }
        Err(SegmentLogError::Trimmed { base: floor })
    }

    pub fn watch_applied(&self, applied: tokio::sync::watch::Receiver<u64>) -> AppliedWatch {
        AppliedWatch { applied, db_log: self.clone() }
    }

    /// Waits until `until` for a committed record after `applied`, sharing one
    /// log long poll among this log's concurrent waiters.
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
                if self.holds_after(applied).await? {
                    tail.found.send_replace(applied.0 + 1);
                }
                return Ok(());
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

    /// Whether a committed record follows `applied`.
    /// A reader below the retained floor also has a record to apply.
    async fn holds_after(&self, applied: Lsn) -> Result<bool> {
        match self.page(next(applied)?, 1).await {
            Ok(page) => Ok(!page.records.is_empty()),
            Err(SegmentLogError::Trimmed { .. }) => Ok(true),
            Err(error) => Err(segment_log_error(error)),
        }
    }

    /// Drops each fenced tail segment whose every record `coverage` covers, oldest first.
    /// Stops at the first the log still needs: the head's predecessor chain reaching it reaches every newer one too.
    /// Drops no segment that ends above `through` either: a suspended writer's segment whose records it has not read.
    pub async fn drop_covered<Keep>(
        &self, coverage: &logkeeper_contract::Checkpoint, roots: &dyn logkeeper_contract::RootFetch, through: Lsn,
        keep_evidence: impl Fn(SegmentRef, Lsn) -> Keep + Send,
    ) -> std::result::Result<(), DropCoveredError>
    where
        Keep: Future<Output = Result<()>> + Send,
    {
        let seat = self.seated_on().map_err(DropCoveredError::Log)?;
        let stand = seat.stand();
        let bases = stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment)).map(|segment| segment.genesis.base);
        let mut dropped = Vec::new();
        for (segment, next) in stand.tail.iter().zip(bases) {
            let end = Lsn(next.0.saturating_sub(1));
            if end > coverage.through.min(through) {
                break;
            }
            match logkeeper_contract::admit_drop(seat.log.head_reads.as_ref(), seat.log.segments.as_ref(), segment, coverage, seat.log.verifier.as_ref(), roots).await {
                Ok(()) => {}
                Err(Refusal::Needed { .. }) => break,
                Err(error) => return Err(DropCoveredError::Log(log_error(error))),
            }
            keep_evidence(segment.clone(), end).await.map_err(DropCoveredError::Evidence)?;
            match seat.log.maintenance.drop_segment(segment, coverage).await {
                Err(WriteError::Definite(Refusal::Needed { .. })) => break,
                result => result.map_err(|error| DropCoveredError::Log(write_error(error)))?,
            }
            dropped.push(segment.id);
        }
        seat.writer.forget(&dropped);
        Ok(())
    }

    /// The log record carrying `record`, a writer's encoded record, under `epoch` at `lsn`, with the witnesses it folds.
    /// `coordinates` place it on the version line; its header carries them, and its seal binds them.
    /// A seated writer's entry folds its seat's unfolded witness, which the writer applies too, so it applies the same
    /// witness replay will; one that does not `fold_witness` carries none.
    /// `masking` is the writer's classification of the record (CONTRACT §5a), which the log marks on the entry.
    pub async fn frame(
        &self, lsn: Lsn, coordinates: crate::frame_header::FrameCoordinates, epoch: WriterEpoch, record: &[u8], fold_witness: bool,
        masking: bool, time: i64, kind: crate::frame_header::FrameKind, birth: Option<crate::frame_header::BirthRecord<'_>>,
        restore: Option<crate::frame_header::RestoredControlFields>,
    ) -> Result<PreparedFrame> {
        let record = pack_record(record)?;
        let witnessed = match &self.seat {
            Some(seat) if fold_witness => seat.witnessed.unfolded(lsn),
            _ => Vec::new(),
        };
        let plain = encode_entry(epoch.0, &witnessed, &record);
        let protection = self.protection.as_ref().ok_or_else(crate::no_writer)?;
        let staged = birth.as_ref().filter(|birth| birth.filter().is_some()).and(self.fork_birth.as_ref()).and_then(|(_, staged)| staged.as_deref());
        let (opening, ciphertext, restore_opening) = protection.seal(lsn, coordinates, time, kind, birth, restore, staged, &plain).await?;
        let fork_filter_digest = opening.header.birth.as_ref().and_then(|birth| birth.filter_digest());
        let commit = opening.commitment()?;
        let digest = opening.header.digest;
        let sealed = commitment::StoredFrame { opening: opening.clone(), ciphertext: &ciphertext }.encode()?;
        let accepted = commitment::StoredFrame { opening, ciphertext: &plain }.encode_opened(sealed.len())?;
        let record = if masking { KeeperRecord::masking(sealed, commit) } else { KeeperRecord::plain(sealed, commit) };
        Ok(PreparedFrame { record, accepted, digest, witnessed, fork_filter_digest, restore_opening })
    }

    pub async fn open_restore_opening(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
    ) -> SegmentLogResult<Option<crate::frame_header::RestoredRecordOpening>> {
        let fault = || self.commitment_fault(segment, at, batch.seal);
        let Ok(frame) = commitment::StoredFrame::decode(&record.bytes) else { return Err(fault().await); };
        match commitment::verify_opening(segment, at, record, batch) {
            Ok(_) => {}
            Err(_) => return Err(fault().await),
        }
        let protection = self.protection.as_ref().ok_or(SegmentLogError::Corrupted)?;
        match protection.open_restore_opening(at, &frame.opening, &record.plain_commit, frame.ciphertext).await {
            Ok(opening) => Ok(opening),
            Err(error) if error.code == "rtdb.log/plain-commitment" => Err(fault().await),
            Err(error) if error.category == AnomalyCategory::Unavailable => Err(SegmentLogError::Unavailable),
            Err(_) => Err(SegmentLogError::Corrupted),
        }
    }

    pub async fn open_frame(
        &self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch,
    ) -> SegmentLogResult<Option<Bytes>> {
        let fault = || self.commitment_fault(segment, at, batch.seal);
        let Ok(frame) = commitment::StoredFrame::decode(&record.bytes) else { return Err(fault().await); };
        if commitment::verify_opening(segment, at, record, batch).is_err() { return Err(fault().await); }
        let protection = self.protection.as_ref().ok_or(SegmentLogError::Corrupted)?;
        let plain = match protection.open(at, &frame.opening, &record.plain_commit, frame.ciphertext).await {
            Ok(Some(plain)) => plain,
            Ok(None) => return Ok(None),
            Err(error) if error.code == "rtdb.log/plain-commitment" => return Err(fault().await),
            Err(error) if error.category == AnomalyCategory::Unavailable => return Err(SegmentLogError::Unavailable),
            Err(_) => return Err(SegmentLogError::Corrupted),
        };
        commitment::StoredFrame { opening: frame.opening, ciphertext: &plain }.encode_opened(record.bytes.len())
            .map(Some).map_err(|_| SegmentLogError::Corrupted)
    }

    async fn commitment_fault(&self, segment: &SegmentRef, at: Lsn, seal: BatchSeal) -> SegmentLogError {
        if let Some(seat) = &self.seat { drop(seat.writer.withdraw().await); }
        if let Some(protection) = &self.protection { protection.fault(segment, at, seal).await; }
        SegmentLogError::Equivocated { held: None, sent: seal }
    }

    pub async fn puncture_frame(&self, at: Lsn, record: &KeeperRecord, segment: &SegmentRef, batch: &logkeeper_contract::PlainBatch) -> Result<()> {
        let fault = match self.open_frame(at, record, segment, batch).await {
            Ok(None) => return Ok(()),
            Ok(Some(_)) => None,
            Err(error @ SegmentLogError::Equivocated { .. }) => Some(error),
            Err(error) => return Err(segment_log_error(error)),
        };
        let frame = match commitment::StoredFrame::decode(&record.bytes) {
            Ok(frame) if fault.is_none() || commitment::verify_opening(segment, at, record, batch).is_ok() => frame,
            _ => return Err(segment_log_error(fault.unwrap_or(SegmentLogError::Corrupted))),
        };
        let protection = self.protection.as_ref().ok_or_else(crate::no_writer)?;
        protection.puncture(at, &frame.opening, frame.ciphertext).await?;
        match fault {
            Some(error) => Err(segment_log_error(error)),
            None => Ok(()),
        }
    }

    /// The one append path: `append(records)`, each at its position, the first after the acknowledged head.
    /// A group is split only at the log's record and byte limits. An error may leave a committed prefix: the
    /// caller reads the head, then resends the identical remainder or withdraws.
    pub async fn append(&self, records: Vec<(Lsn, KeeperRecord)>) -> SegmentLogResult<Lsn> {
        self.append_witnessed(records).await.map(|(head, _)| head)
    }

    /// As `append`, with the interval the keepers witnessed at it: across its groups, the least `lo` and the greatest
    /// `hi`, so `hi` bounds the instant the last of them was acknowledged.
    pub async fn append_witnessed(
        &self, records: Vec<(Lsn, KeeperRecord)>,
    ) -> SegmentLogResult<(Lsn, Option<TimeWitness>)> {
        let mut witnessed: Option<TimeWitness> = None;
        let seat = self.seated_on()?;
        let first = records.first().ok_or(SegmentLogError::Unavailable)?.0;
        for (index, (lsn, record)) in records.iter().enumerate() {
            if first.0.checked_add(index as u64) != Some(lsn.0) {
                return Err(SegmentLogError::Unavailable);
            }
            if record.bytes.len() > APPEND_BYTES {
                return Err(SegmentLogError::TooLarge { max: APPEND_BYTES });
            }
        }
        let mut records = records.into_iter().peekable();
        let mut head = Lsn(0);
        while let Some(&(at, _)) = records.peek() {
            let mut bytes = 0;
            let mut group = Vec::new();
            while let Some((_, record)) = records.peek() {
                if group.len() == APPEND_RECORDS || bytes + record.bytes.len() > APPEND_BYTES {
                    break;
                }
                bytes += record.bytes.len();
                group.push(records.next().expect("peeked record").1);
            }
            let expected = Lsn(at.0 + (group.len() as u64 - 1));
            let appended = seat.writer.append(at, group).await.map_err(write_error)?;
            seat.witnessed.committed(at, appended.end);
            seat.witnessed.witnessed(appended.end, appended.witnessed.clone());
            if let Some(feed) = seat.log.scoped_heads.as_ref().and_then(|heads| heads.head_feed()) {
                let stand = seat.stand();
                let genesis = &stand.segment.genesis;
                feed.notifier().publish_key(&genesis.db.pool, genesis.feed_key.as_bytes(), genesis.db.db.0, true);
            }
            witnessed = Some(match witnessed.take() {
                None => appended.witnessed,
                Some(mut across) => {
                    across.lo = across.lo.min(appended.witnessed.lo);
                    across.hi = across.hi.max(appended.witnessed.hi);
                    across.acks.extend(appended.witnessed.acks);
                    across
                }
            });
            head = appended.end;
            if head != expected {
                return Err(SegmentLogError::Unavailable);
            }
        }
        Ok((head, witnessed))
    }
}

/// A seated read's refusal as the log reports it: a fenced segment is a successor's promise above `epoch`.
pub fn log_error(error: Refusal) -> SegmentLogError {
    match error {
        Refusal::Fenced => SegmentLogError::Fenced,
        Refusal::Expired => SegmentLogError::Expired,
        Refusal::Gap { accepted } => SegmentLogError::Conflict { head: accepted },
        Refusal::NotWriter | Refusal::NotInScope => SegmentLogError::Unauthorized,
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
        Refusal::Corrupted => SegmentLogError::Corrupted,
        Refusal::Equivocated { held, sent } => SegmentLogError::Equivocated { held: held.map(|held| *held), sent: *sent },
        Refusal::NotSilent { .. }
        | Refusal::FormatUnsupported
        | Refusal::HeadMoved { .. }
        | Refusal::TailBeyondRoot { .. }
        | Refusal::RootBeyondTail { .. }
        | Refusal::UnprovenLoss
        | Refusal::StaleRoot { .. }
        | Refusal::ChainMismatch { .. }
        | Refusal::InvalidFence
        | Refusal::InvalidBasis
        | Refusal::ForkParent
        | Refusal::RootUnavailable
        | Refusal::NotLost
        | Refusal::Exists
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

/// The plaintext of a log entry: the writer epoch, the count of folded witnesses and each one's `through`, `lo`, `hi`, ack count and each ack's
/// keeper and time, then the record.
fn encode_entry(epoch: u64, witnessed: &[crate::FoldedWitness], record: &[u8]) -> Vec<u8> {
    let witnessed = &witnessed[..witnessed.len().min(usize::from(u8::MAX))];
    let header: usize = witnessed.iter().map(|folded| 25 + 24 * folded.witness.acks.len().min(usize::from(u8::MAX))).sum();
    let mut bytes = Vec::with_capacity(9 + header + record.len());
    bytes.extend_from_slice(&epoch.to_be_bytes());
    bytes.push(witnessed.len() as u8);
    for crate::FoldedWitness { through, witness } in witnessed {
        bytes.extend_from_slice(&through.0.to_be_bytes());
        bytes.extend_from_slice(&witness.lo.to_be_bytes());
        bytes.extend_from_slice(&witness.hi.to_be_bytes());
        let acks = &witness.acks[..witness.acks.len().min(usize::from(u8::MAX))];
        bytes.push(acks.len() as u8);
        for (keeper, at) in acks {
            bytes.extend_from_slice(&keeper.0.to_be_bytes());
            bytes.extend_from_slice(&at.to_be_bytes());
        }
    }
    bytes.extend_from_slice(record);
    bytes
}

fn decode_entry(bytes: &[u8]) -> Result<(u64, Vec<crate::FoldedWitness>, &[u8])> {
    use logkeeper_contract::{KeeperId, TimeWitness};
    let malformed = || Anomaly::fault("rtdb/log-entry", "A log entry's header is malformed");
    let (epoch, rest) = bytes.split_first_chunk::<8>()
        .ok_or_else(|| Anomaly::fault("rtdb/log-entry", "A log entry has no writer epoch"))?;
    let (count, mut rest) = rest.split_first().ok_or_else(malformed)?;
    let chunk8 = |rest: &mut &[u8]| -> Result<[u8; 8]> {
        let (value, tail) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        *rest = tail;
        Ok(*value)
    };
    let mut witnessed = Vec::with_capacity(usize::from(*count));
    for _ in 0..*count {
        let through = Lsn(u64::from_be_bytes(chunk8(&mut rest)?));
        let lo = i64::from_be_bytes(chunk8(&mut rest)?);
        let hi = i64::from_be_bytes(chunk8(&mut rest)?);
        let (acks_count, tail) = rest.split_first().ok_or_else(malformed)?;
        rest = tail;
        let mut acks = Vec::with_capacity(usize::from(*acks_count));
        for _ in 0..*acks_count {
            let (keeper, tail) = rest.split_first_chunk::<16>().ok_or_else(malformed)?;
            rest = tail;
            acks.push((KeeperId(u128::from_be_bytes(*keeper)), i64::from_be_bytes(chunk8(&mut rest)?)));
        }
        if lo > hi {
            return Err(malformed());
        }
        witnessed.push(crate::FoldedWitness { through, witness: TimeWitness { lo, hi, acks } });
    }
    Ok((u64::from_be_bytes(*epoch), witnessed, rest))
}

/// The entry `bytes` as [`SegmentLog::frame`] laid it out.
pub fn unframe(bytes: &[u8]) -> Result<Framed> {
    let (payload, _) = commitment::StoredFrame::opened(bytes)?;
    unframe_payload(payload.ciphertext)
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
        .map_err(|error| Anomaly::fault("rtdb/log-record-compression", error.to_string()))?;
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
    let invalid = || Anomaly::fault("rtdb/log-record-compression", "Invalid compressed log record");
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
        .ok_or_else(|| Anomaly::fault("rtdb/log-exhausted", "The log has no next position"))
}

/// The log moved backwards: its head is below what this process applied,
/// or a position it applied holds a different record. A log never
/// rewinds, so nothing here repairs it: the caller withdraws its writer and
/// refuses until an operator investigates.
/// The cell's limits, all set: what a funded write or a timed Store append needs from its log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellLimits {
    pub max_record_bytes: usize,
    pub quota_bytes: u64,
    pub quiet_micros: u64,
    pub db_log: crate::LogId,
}

pub const CELL_LIMITS_UNSET: &str = "rtdb/cell-limits-unset";

pub fn cell_limits_unset() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, CELL_LIMITS_UNSET,
        "The log names no cell limits (record cap, quota, writer silence and log); funded writes and timed Store appends wait for them")
}

pub fn log_regressed(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb/log-regressed", format!("The log regressed: {detail}"))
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

/// The code of a write the log refused, appending nothing, because its segment reached its lifetime: the writer rolls
/// at once, and a retry lands on the fresh segment.
pub const SEGMENT_EXPIRED: &str = "rtdb/segment-expired";

/// The code of an append a keeper answered as equivocation: an incident, since two processes hold one writer key.
pub const WRITER_EQUIVOCATED: &str = "rtdb/writer-equivocated";

pub fn segment_log_error(error: SegmentLogError) -> Anomaly {
    let (category, code) = match error {
        SegmentLogError::Fenced | SegmentLogError::Unauthorized => {
            (AnomalyCategory::Unavailable, "rtdb/writer-fenced")
        }
        SegmentLogError::Expired => (AnomalyCategory::Unavailable, SEGMENT_EXPIRED),
        SegmentLogError::Ended { split: true, .. } => return Anomaly::ended(),
        SegmentLogError::Ended { split: false, .. } => (AnomalyCategory::NotFound, "rtdb/database-ended"),
        SegmentLogError::Conflict { .. } => (AnomalyCategory::Conflict, "rtdb/log-conflict"),
        SegmentLogError::Trimmed { .. } => (AnomalyCategory::Incorrect, rtdb_value::error::HISTORY_WINDOW),
        SegmentLogError::TooLarge { .. } => {
            (AnomalyCategory::Incorrect, "rtdb/log-record-too-large")
        }
        SegmentLogError::Full => (AnomalyCategory::Busy, "rtdb/log-full"),
        SegmentLogError::NotFound => (AnomalyCategory::NotFound, "rtdb/unknown-database"),
        SegmentLogError::Unavailable => (AnomalyCategory::Unavailable, "rtdb/log-unavailable"),
        SegmentLogError::Corrupted => (AnomalyCategory::Fault, "rtdb/log-corrupted"),
        SegmentLogError::Equivocated { .. } => (AnomalyCategory::Interrupted, WRITER_EQUIVOCATED),
    };
    let anomaly = Anomaly::new(category, code, error.to_string());
    if matches!(error, SegmentLogError::TooLarge { .. }) { anomaly.with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded) } else { anomaly }
}

/// The log's linearizable head and the last masking record at or below it, from one probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuorumHead {
    pub head: u64,
    pub last_masking: u64,
}

impl QuorumHead {
    /// Whether a head committed through `committed` reads every cut at or below it as this one does.
    pub fn agrees_through(self, committed: u64) -> Result<bool> {
        if self.head < committed {
            return Err(log_head_regressed(Lsn(self.head), Lsn(committed)));
        }
        Ok(self.last_masking <= committed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_scan_unchanged_tail_requires_the_same_head_floor_and_position() {
        let frame = Bytes::from_static(b"frame");
        let page = Page { floor: Lsn(2), head: Lsn(3), records: vec![(Lsn(3), frame.clone())] };
        assert_eq!(page.clone().unchanged_tail(Lsn(3), Lsn(2)).unwrap(), Some(frame));
        assert_eq!(page.clone().unchanged_tail(Lsn(2), Lsn(2)).unwrap(), None);
        assert_eq!(page.clone().unchanged_tail(Lsn(3), Lsn(1)).unwrap(), None);
        assert_eq!(page.clone().unchanged_tail(Lsn(4), Lsn(2)).unwrap_err().code, "rtdb/log-regressed");
        let wrong_position = Page { records: vec![(Lsn(2), Bytes::new())], ..page };
        assert_eq!(wrong_position.unchanged_tail(Lsn(3), Lsn(2)).unwrap(), None);
    }

    #[test]
    fn a_regressed_log_is_one_fault() {
        let shortened = log_head_regressed(Lsn(41), Lsn(50));
        assert_eq!(shortened.code, "rtdb/log-regressed");
        assert!(shortened.message.unwrap().contains("ends at 41"));
        let rewritten = log_record_regressed(Lsn(50));
        assert_eq!(rewritten.code, "rtdb/log-regressed");
        assert!(rewritten.message.unwrap().contains("position 50"));
    }

    #[test]
    fn compressed_log_record_requires_a_bounded_exact_expanded_length() {
        let record = vec![42; APPEND_BYTES];
        let mut frame = pack_record(&record).unwrap();
        assert_eq!(unpack_record(&frame).unwrap(), record);
        let start = COMPRESSED_RECORD_HEADER.len();
        frame[start..start + 4].copy_from_slice(&((MAX_DECODED_RECORD_BYTES + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code, "rtdb/log-record-compression");
        frame[start..start + 4].copy_from_slice(&((record.len() + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code, "rtdb/log-record-compression");
    }

    #[test]
    fn the_new_frame_refuses_the_previous_plaintext_entry() {
        let bytes = encode_entry(7, &[], b"record");
        assert_eq!(unframe(&bytes).unwrap_err().code, "rtdb.log/record-opening");
    }

    #[test]
    fn an_entry_carries_its_writer_epoch_ahead_of_the_record() {
        let encoded = encode_entry(7, &[], b"record");
        assert_eq!(decode_entry(&encoded).unwrap(), (7, Vec::new(), &b"record"[..]));
        assert!(decode_entry(&encoded[..7]).is_err());
    }

    #[test]
    fn an_entry_folds_each_witnessed_interval_with_its_position_and_acks_into_its_header() {
        use logkeeper_contract::{KeeperId, TimeWitness};
        let witnessed = vec![
            crate::FoldedWitness { through: Lsn(3), witness: TimeWitness { lo: 700, hi: 1_000, acks: vec![(KeeperId(1), 1_000), (KeeperId(2), 700)] } },
            crate::FoldedWitness { through: Lsn(5), witness: TimeWitness { lo: 1_100, hi: 1_100, acks: vec![(KeeperId(3), 1_100)] } },
        ];
        let encoded = encode_entry(7, &witnessed, b"record");
        assert_eq!(decode_entry(&encoded).unwrap(), (7, witnessed, &b"record"[..]));
        assert!(decode_entry(&encoded[..20]).is_err());
    }
}

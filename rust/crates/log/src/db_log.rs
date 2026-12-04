//! The database's log: the segments of its log a writer's seat names (SPEC r4 §2).
//! Authority over the log is the segment the writer's own head CAS installed; a seal fences the segment's appends and
//! drops, so nothing here checks it again.
//! Records go to the log as plaintext: the log client seals each under its segment's key (IDEAL §0.1).

use std::sync::Arc;

use rtdb_format::db_log::Record;
use rtdb_index::fold_meta::FoldMetaEffect;
use rtdb_logkeeper::{DbLogError, Lsn, Page, Record as DbLogRecord, Result as DbLogResult};
use rtdb_tx::transact::{Effect, TransactionRecord};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

const PAGE_SIZE: usize = 128;
/// The most records and bytes one `append` carries.
const APPEND_RECORDS: usize = 4096;
const APPEND_BYTES: usize = 4 * 1024 * 1024;
mod record_frame;
pub mod replay_order;
use record_frame::{COMPRESSED_RECORD_HEADER, Frame, MAX_DECODED_RECORD_BYTES};

pub fn retained_charge(payload_len: usize) -> u64 {
    payload_len.max(1) as u64
}

/// A writer's epoch: the head version its own seal installed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Epoch(pub u64);

#[derive(Clone)]
pub struct DbLog {
    pub database: Uuid,
    tail: Arc<TailPoll>,
    /// The segment this database writes, once it observed its own head CAS install it (SPEC r4 §2.3).
    seat: Option<Seat>,
}

/// A writer's segment, the only one its appends go to, and the fenced segments before it that hold the records above
/// the root it opened from, oldest first.
#[derive(Clone)]
pub struct Seat {
    pub log: Arc<dyn rtdb_logkeeper::log::Log>,
    pub segment: rtdb_logkeeper::log::SegmentRef,
    pub tail: Vec<rtdb_logkeeper::log::SegmentRef>,
    /// The writer's entries carry it; a fenced segment reads as a successor's promise above it.
    pub epoch: Epoch,
    /// Takes each append's witnessed interval, and gives it to the next entry this writer seals.
    pub witnessed: Arc<crate::WitnessedTime>,
}

/// A fresh round's answer to a seated database (SPEC §5).
#[derive(Clone, Copy, Debug)]
pub enum FreshHead {
    /// The round answered on the seat's own segment: `head` is its committed target.
    Held { head: Lsn, last_masking: Lsn, epoch: Epoch },
    /// The head names another segment, or is parked or ended: a successor fenced the seat's segment.
    Fenced,
    /// The round answered on the seat's own segment with records above its commit: the tail is still moving, so the
    /// round names no head. A plain reader answers it as `Unavailable` ([`Self::committed`]).
    Uncommitted,
}

impl FreshHead {
    /// This answer, or `Unavailable` while the tail is moving: what a reader that needs a head makes of it.
    pub fn committed(self) -> DbLogResult<Self> {
        match self {
            Self::Uncommitted => Err(DbLogError::Unavailable),
            held_or_fenced => Ok(held_or_fenced),
        }
    }

    /// The head, while this database writes the head's segment at `epoch`; `Unavailable` while the tail is moving.
    pub fn held_at(self, epoch: Epoch) -> DbLogResult<Option<Lsn>> {
        match self {
            Self::Held { head, epoch: held, .. } if held == epoch => Ok(Some(head)),
            Self::Held { .. } | Self::Fenced => Ok(None),
            Self::Uncommitted => Err(DbLogError::Unavailable),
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

pub struct Entry {
    pub epoch: Epoch,
    pub record: Record,
    /// The interval the keepers witnessed at an earlier append, folded into this entry's signed header: read on
    /// decode, and set on encode to what the seat folded.
    pub witnessed: Vec<crate::FoldedWitness>,
}

impl DbLog {
    pub fn new(database: Uuid) -> Self {
        Self { database, tail: Arc::default(), seat: None }
    }

    /// The number this log is traced and acknowledged under: its database id.
    pub fn number(&self) -> u128 {
        self.database.as_u128()
    }

    /// This log with its appends going to `seat`'s segment.
    pub fn seated(&self, seat: Seat) -> Self {
        Self { seat: Some(seat), ..self.clone() }
    }

    pub fn seat(&self) -> Option<&Seat> { self.seat.as_ref() }

    /// The seat a page, an append or a drop goes through: a database with none reads only what storage holds.
    fn seated_on(&self) -> DbLogResult<&Seat> {
        self.seat.as_ref().ok_or(DbLogError::Unavailable)
    }

    /// The cell's limits the seat's log names: none without a seat, or on a log given none.
    fn log_limits(&self) -> Option<rtdb_logkeeper::log::LogLimits> {
        self.seat.as_ref().and_then(|seat| seat.log.limits())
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
    pub fn db_log(&self) -> Option<rtdb_logkeeper::LogId> {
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
    pub async fn head(&self) -> DbLogResult<Lsn> {
        match self.fresh_head().await? {
            FreshHead::Held { head, .. } => Ok(head),
            FreshHead::Fenced => Err(log_error(rtdb_logkeeper::log::LogError::Fenced)),
            FreshHead::Uncommitted => Err(DbLogError::Unavailable),
        }
    }

    /// The head by the one reader rule: a `Log::fresh` round sent after this call began, answered by an all-unfenced
    /// quorum with `commit ≥ target`. Never the seat's cached segment, which a successor may have fenced.
    pub async fn fresh_head(&self) -> DbLogResult<FreshHead> {
        use rtdb_logkeeper::log::{DbId, Fresh, LogError};
        let seat = self.seated_on()?;
        match seat.log.fresh(DbId(self.database)).await {
            Ok(Fresh::Hot { segment, query, .. }) if segment.id == seat.segment.id => {
                if !query.committed() {
                    return Ok(FreshHead::Uncommitted);
                }
                Ok(FreshHead::Held { head: query.target, last_masking: query.last_masking.min(query.target), epoch: seat.epoch })
            }
            Ok(Fresh::Hot { .. } | Fresh::Settled(_)) | Err(LogError::Fenced) => Ok(FreshHead::Fenced),
            // No round answers while the head still names a fenced segment no successor has replaced yet, nor while the
            // seat's own segment holds records above its commit. The seat's own fence is final, so it settles that this
            // seat no longer writes, though it answers no head; records above the commit are the tail moving.
            Err(LogError::Unavailable) => match seat.log.query(&seat.segment).await {
                Ok(query) if query.fenced => Ok(FreshHead::Fenced),
                Ok(query) if !query.committed() => Ok(FreshHead::Uncommitted),
                Ok(_) | Err(_) => Err(DbLogError::Unavailable),
            },
            Err(error) => Err(log_error(error)),
        }
    }

    pub async fn read(&self, from: Lsn) -> DbLogResult<Page> {
        self.page(from, PAGE_SIZE).await
    }

    async fn page(&self, from: Lsn, limit: usize) -> DbLogResult<Page> {
        let seat = self.seated_on()?;
        // Only the writer drops a segment, and only under a checkpoint through its end, so the oldest segment it names is
        // the floor a page reports.
        let floor = seat.tail.first().unwrap_or(&seat.segment).genesis.base;
        let segments: Vec<_> = std::iter::once(&seat.segment).chain(seat.tail.iter().rev()).collect();
        for (newer, segment) in segments.iter().enumerate() {
            if from < segment.genesis.base {
                continue;
            }
            let page = match seat.log.read(segment, from, limit).await {
                Ok(page) => page,
                // Dropped under a checkpoint through its end.
                Err(rtdb_logkeeper::log::LogError::NotFound) if newer > 0 => {
                    return Err(DbLogError::Trimmed { base: segments[newer - 1].genesis.base });
                }
                // Its segment key went with a drop, so it is below a checkpoint's root: a reader falls back to that root.
                Err(rtdb_logkeeper::log::LogError::Punctured) => {
                    return Err(DbLogError::Trimmed { base: Lsn(from.0.saturating_add(1)) });
                }
                // Trimmed under a covering checkpoint: the keepers retain the segment from `base`.
                Err(rtdb_logkeeper::log::LogError::Trimmed { base }) => return Err(DbLogError::Trimmed { base }),
                Err(error) => return Err(log_error(error)),
            };
            let records = page.records.into_iter().map(|(at, record)| (at, record.bytes)).collect();
            return Ok(Page { floor, head: page.committed, ended: false, records });
        }
        Err(DbLogError::Trimmed { base: floor })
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
            Err(DbLogError::Trimmed { .. }) => Ok(true),
            Err(error) => Err(db_log_error(error)),
        }
    }

    /// Drops each fenced tail segment whose every record `coverage` covers, oldest first.
    /// Stops at the first the log still needs: the head's predecessor chain reaching it reaches every newer one too.
    pub async fn drop_covered(&mut self, coverage: &rtdb_logkeeper::log::Checkpoint) -> DbLogResult<()> {
        let seat = self.seated_on()?;
        let bases = seat.tail.iter().skip(1).chain(std::iter::once(&seat.segment)).map(|segment| segment.genesis.base);
        let mut dropped = 0;
        for (segment, next) in seat.tail.iter().zip(bases) {
            if next.0.saturating_sub(1) > coverage.through.0 {
                break;
            }
            match seat.log.drop_segment(segment, coverage).await {
                Err(rtdb_logkeeper::log::LogError::Needed { .. }) => break,
                result => result.map_err(log_error)?,
            }
            dropped += 1;
        }
        // A dropped segment holds nothing to read or drop again: the root covers it.
        if let Some(seat) = self.seat.as_mut() {
            seat.tail.drain(..dropped);
        }
        Ok(())
    }

    /// `settled` is what a `Settle` takes hold of: the timed transaction's effects, which the record doesn't name.
    /// A seated writer's entry folds its seat's unfolded witness, which `entry` takes too, so the writer applies the
    /// same witness replay will.
    /// A `RootPublish` carries none: its root was cut from the fold metadata before it, which replay checks it against
    /// after folding the entry's witness, so the next entry carries the witness instead.
    pub async fn encode(&self, lsn: Lsn, entry: &mut Entry, settled: Option<&[Effect]>) -> Result<DbLogRecord> {
        let record = pack_record(&entry.record)?;
        entry.witnessed = match (&entry.record, &self.seat) {
            (Record::RootPublish(_), _) | (_, None) => Vec::new(),
            (_, Some(seat)) => seat.witnessed.unfolded(lsn),
        };
        let bytes = encode_entry(entry.epoch.0, &entry.witnessed, &record);
        Ok(if masking(&entry.record, settled)? { DbLogRecord::masking(bytes) } else { DbLogRecord::plain(bytes) })
    }

    pub async fn decode(&self, _at: Lsn, bytes: &[u8]) -> Result<Entry> {
        let (epoch, witnessed, record) = decode_entry(bytes)?;
        Ok(Entry { epoch: Epoch(epoch), record: unpack_record(record)?, witnessed })
    }

    pub async fn decode_charged(&self, lsn: Lsn, bytes: &[u8]) -> Result<(Entry, u64)> {
        Ok((self.decode(lsn, bytes).await?, retained_charge(bytes.len())))
    }

    /// The one append path: `append(records)`, each at its position, the first after the acknowledged head.
    /// A group is split only at the log's record and byte limits. An error may leave a committed prefix: the
    /// caller reads the head, then resends the identical remainder or withdraws.
    pub async fn append(&self, records: Vec<(Lsn, DbLogRecord)>) -> DbLogResult<Lsn> {
        self.append_witnessed(records).await.map(|(head, _)| head)
    }

    /// As `append`, with the interval the keepers witnessed at it: across its groups, the least `lo` and the greatest
    /// `hi`, so `hi` bounds the instant the last of them was acknowledged.
    pub async fn append_witnessed(
        &self, records: Vec<(Lsn, DbLogRecord)>,
    ) -> DbLogResult<(Lsn, Option<rtdb_logkeeper::log::TimeWitness>)> {
        let mut witnessed: Option<rtdb_logkeeper::log::TimeWitness> = None;
        let seat = self.seated_on()?;
        let first = records.first().ok_or(DbLogError::Unavailable)?.0;
        for (index, (lsn, record)) in records.iter().enumerate() {
            if first.0.checked_add(index as u64) != Some(lsn.0) {
                return Err(DbLogError::Unavailable);
            }
            if record.bytes.len() > APPEND_BYTES {
                return Err(DbLogError::TooLarge { max: APPEND_BYTES });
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
            let appended = seat.log.append(&seat.segment, at, group).await.map_err(log_error)?;
            seat.witnessed.committed(at, appended.end);
            seat.witnessed.witnessed(appended.end, appended.witnessed.clone());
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
                return Err(DbLogError::Unavailable);
            }
        }
        Ok((head, witnessed))
    }
}

/// A seated append's refusal as the log reports it: a fenced segment is a successor's promise above `epoch`.
pub fn log_error(error: rtdb_logkeeper::log::LogError) -> DbLogError {
    use rtdb_logkeeper::log::LogError;
    match error {
        LogError::Fenced => DbLogError::Fenced,
        LogError::Expired => DbLogError::Expired,
        LogError::Gap { accepted } => DbLogError::Conflict { head: accepted },
        LogError::NotWriter | LogError::NotInScope => DbLogError::Unauthorized,
        LogError::Ended => DbLogError::Ended { size: Lsn(0) },
        LogError::NotFound => DbLogError::NotFound,
        // A read maps them in `page`, which knows the position; no other call meets them.
        LogError::Punctured => DbLogError::Unavailable,
        LogError::Trimmed { base } => DbLogError::Trimmed { base },
        LogError::TooLarge { max } => DbLogError::TooLarge { max },
        LogError::Full => DbLogError::Full,
        LogError::Corrupted => DbLogError::Corrupted,
        LogError::NotSilent { .. }
        | LogError::FormatUnsupported
        | LogError::Moved { .. }
        | LogError::TailBeyondRoot { .. }
        | LogError::RootBeyondTail { .. }
        | LogError::UnprovenLoss
        | LogError::StaleRoot { .. }
        | LogError::ChainMismatch { .. }
        | LogError::InvalidFence
        | LogError::InvalidBasis
        | LogError::ForkParent
        | LogError::RootUnavailable
        | LogError::NotLost
        | LogError::Exists
        | LogError::NotFenced
        | LogError::Needed { .. }
        | LogError::Busy
        | LogError::Unavailable => DbLogError::Unavailable,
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
    use rtdb_logkeeper::log::{KeeperId, TimeWitness};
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

fn pack_record(record: &Record) -> Result<Vec<u8>> {
    let bytes = record.encode()?;
    if bytes.len() < APPEND_BYTES / 2 {
        return Ok(bytes);
    }
    if bytes.len() > MAX_DECODED_RECORD_BYTES {
        return Err(db_log_error(DbLogError::TooLarge { max: MAX_DECODED_RECORD_BYTES }));
    }
    let compressed = zstd::bulk::compress(&bytes, 1)
        .map_err(|error| Anomaly::fault("rtdb/log-record-compression", error.to_string()))?;
    let frame_length = COMPRESSED_RECORD_HEADER.len() + size_of::<u32>() + compressed.len();
    if frame_length >= bytes.len() {
        return Ok(bytes);
    }
    let mut frame = Vec::with_capacity(frame_length);
    frame.extend_from_slice(COMPRESSED_RECORD_HEADER);
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(&compressed);
    Ok(frame)
}

fn unpack_record(bytes: &[u8]) -> Result<Record> {
    let invalid = || Anomaly::fault("rtdb/log-record-compression", "Invalid compressed log record");
    match record_frame::split(bytes) {
        Frame::Plain(bytes) => Record::decode(bytes),
        Frame::Invalid => Err(invalid()),
        Frame::Compressed { bytes, length } => {
            let decoded = zstd::bulk::decompress(bytes, length).map_err(|_| invalid())?;
            if decoded.len() != length {
                return Err(invalid());
            }
            Record::decode(&decoded)
        }
    }
}

/// Whether `record` can change what a cut below its own position reads: a row it erases, custody it revokes or
/// transfers (CONTRACT §5a). A reader may serve such a cut from a head behind the log only
/// while no masking record lies between that head and the log's.
/// A floor raise is not masking: it leaves the versions at a cut as they were, and only makes the cut refusable.
/// A `Settle` is classified by `settled`, the effects it takes hold of, which only its writer knows.
pub fn masking(record: &Record, settled: Option<&[Effect]>) -> Result<bool> {
    let settles = || settled.map(|effects| effects.iter().any(effect_masks)).ok_or_else(unclassified_settle);
    Ok(match record {
        Record::Tx { payload, .. } => match TransactionRecord::decode(payload)? {
            TransactionRecord::Tx(tx) => tx.effects().iter().any(effect_masks),
            TransactionRecord::Settle { .. } => settles()?,
            TransactionRecord::Refuse { .. } => false,
        },
        Record::Settle { .. } => settles()?,
        Record::Refuse { .. } => false,
        // The erase it arms masked when it committed.
        Record::EraseRecorded { .. } => false,
        // A page a cut below it read may no longer open, the inherited erase's included, which this log never carried.
        Record::Punctured { .. } => true,
        Record::HistoryWindow { .. } | Record::StorePurgeFloor { .. } | Record::StorePurgeReclaim { .. } => false,
        Record::FormatFloor { .. } => false,
        Record::RootPublish(_) | Record::Publish(_) | Record::Removed { .. } | Record::FlushCut { .. } => false,
        // Sketches feed planning's estimates, never a row a cut reads.
        Record::SketchesDropped { .. } => false,
        Record::Pin(_) | Record::Unpin { .. } | Record::StoreHold { .. } => false,
        Record::Fork { .. } | Record::ForkReleased { .. } | Record::Forked { .. } | Record::ForkMaterialized { .. } => false,
        Record::HistoryPin { .. } | Record::HistoryPinReleased { .. } => false,
        // A restore hides every version above its time from the cuts it reaches back over.
        Record::Restored { .. } => true,
        Record::Commissioned | Record::Beacon => false,
    })
}

fn unclassified_settle() -> Anomaly {
    Anomaly::fault("rtdb/log-settle-unclassified", "A Settle is appended without the effects it settles")
}

fn effect_masks(effect: &Effect) -> bool {
    match effect {
        Effect::Erase { .. } | Effect::EraseIid { .. } => true,
        Effect::Meta(change) => fold_meta_masks(change),
        Effect::Put { .. } | Effect::Delete { .. } | Effect::StoreReading(_) | Effect::StoreKey(_)
        | Effect::StoreSize { .. } | Effect::CountGroup { .. } => false,
    }
}

fn fold_meta_masks(change: &FoldMetaEffect) -> bool {
    match change {
        FoldMetaEffect::RevokeCustodyGroup { .. } | FoldMetaEffect::NativeCustodyTransfer { .. }
        | FoldMetaEffect::NativeDependentCustody(_) => true,
        FoldMetaEffect::CustodyRelease(_) => false,
        FoldMetaEffect::ReclaimStoreHistory { .. } | FoldMetaEffect::SetHistoryWindow { .. } => false,
        FoldMetaEffect::AttachDatabase { .. } | FoldMetaEffect::DetachDatabase { .. } => false,
        // A cut below the head reads the definitions in force at its own system time.
        FoldMetaEffect::Define { .. } => false,
        FoldMetaEffect::CreateCustodyGroup { .. } | FoldMetaEffect::ReserveCustodyPlacement { .. }
        | FoldMetaEffect::ActivateCustodyOccurrence { .. } | FoldMetaEffect::ActivateDerivedCustodyOccurrence { .. }
        | FoldMetaEffect::ScopedHold { .. } => false,
        FoldMetaEffect::RetainStoreHold { .. } | FoldMetaEffect::ReleaseStoreHold { .. }
        | FoldMetaEffect::ExpireStoreHolds { .. } => false,
        FoldMetaEffect::StoreWriterFence { .. } | FoldMetaEffect::StoreWriterHandoff { .. }
        | FoldMetaEffect::ClaimStoreWriter { .. } => false,
        FoldMetaEffect::ForkPinned { .. } | FoldMetaEffect::ForkReleased { .. } | FoldMetaEffect::ForkMaterialized { .. } => false,
        FoldMetaEffect::Pin { .. } | FoldMetaEffect::ReleasePin { .. } | FoldMetaEffect::Witnessed { .. } => false,
        FoldMetaEffect::BindSource { .. } | FoldMetaEffect::AdvanceSource { .. } => false,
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
    pub db_log: rtdb_logkeeper::LogId,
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

pub fn db_log_error(error: DbLogError) -> Anomaly {
    let (category, code) = match error {
        DbLogError::Fenced | DbLogError::Unauthorized => {
            (AnomalyCategory::Unavailable, "rtdb/writer-fenced")
        }
        DbLogError::Expired => (AnomalyCategory::Unavailable, SEGMENT_EXPIRED),
        DbLogError::Ended { .. } => (AnomalyCategory::NotFound, "rtdb/database-ended"),
        DbLogError::Conflict { .. } => (AnomalyCategory::Conflict, "rtdb/log-conflict"),
        DbLogError::Trimmed { .. } => (AnomalyCategory::Incorrect, rtdb_index::read::HISTORY_WINDOW),
        DbLogError::TooLarge { .. } => {
            (AnomalyCategory::Incorrect, "rtdb/log-record-too-large")
        }
        DbLogError::Full => (AnomalyCategory::Busy, "rtdb/log-full"),
        DbLogError::NotFound => (AnomalyCategory::NotFound, "rtdb/unknown-database"),
        DbLogError::Unavailable => (AnomalyCategory::Unavailable, "rtdb/log-unavailable"),
        DbLogError::Corrupted => (AnomalyCategory::Fault, "rtdb/log-corrupted"),
    };
    let anomaly = Anomaly::new(category, code, error.to_string());
    if matches!(error, DbLogError::TooLarge { .. }) { anomaly.with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded) } else { anomaly }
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
        let record = Record::Tx { payload: vec![42; APPEND_BYTES], objects: vec![] };
        let mut frame = pack_record(&record).unwrap();
        let start = COMPRESSED_RECORD_HEADER.len();
        frame[start..start + 4].copy_from_slice(&((MAX_DECODED_RECORD_BYTES + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code, "rtdb/log-record-compression");
        frame[start..start + 4].copy_from_slice(&((record.encode().unwrap().len() + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code, "rtdb/log-record-compression");
    }

    #[test]
    fn erases_and_custody_revocations_mask_older_cuts_and_row_writes_and_floor_raises_do_not() {
        use rtdb_types::{EntityId, Interval, TableRef};
        let table = TableRef::new("public", "notes");
        let id = EntityId::Integer(1);

        assert!(effect_masks(&Effect::Erase { table: table.clone(), id: id.clone() }));
        assert!(effect_masks(&Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] })));
        assert!(!effect_masks(&Effect::Delete { table, id, valid: Interval::ALL }));
        assert!(!effect_masks(&Effect::Meta(FoldMetaEffect::CreateCustodyGroup { group: [5; 16] })));
        for change in [FoldMetaEffect::SetHistoryWindow { micros: 5 }, FoldMetaEffect::ReclaimStoreHistory { keep_from: 5 },
            FoldMetaEffect::ExpireStoreHolds { lower: 5 }]
        {
            assert!(!effect_masks(&Effect::Meta(change.clone())), "{change:?}");
        }

        for record in [Record::FlushCut { tx_lsn: 1, seal: [0; rtdb_format::db_log::BATCH_SEAL_BYTES] }, Record::Refuse { tx_lsn: 1 }, Record::EraseRecorded { at: 3 },
            Record::Removed { names: Vec::new() }, root_publish(), Record::HistoryWindow { micros: 5 },
            Record::FormatFloor { version: 2 }]
        {
            assert!(!masking(&record, None).unwrap(), "{record:?}");
        }
        assert!(masking(&Record::Punctured { issuer: uuid::Uuid::from_u128(1), erase: 3 }, None).unwrap(), "a puncture is masking");
    }

    #[test]
    fn a_settle_masks_iff_the_effects_it_settles_erase() {
        use rtdb_types::{EntityId, Interval, StructFields, TableRef, Value};
        let table = TableRef::new("public", "notes");
        let put = Effect::Put { table: table.clone(), valid: Interval::ALL, cells: StructFields::from([("_id".into(), Value::I64(1))]) };
        let erase = Effect::Erase { table, id: EntityId::Integer(1) };
        let settle = Record::Settle { tx_lsn: 1 };

        assert!(!masking(&settle, Some(&[put.clone(), put.clone()][..])).unwrap());
        assert!(masking(&settle, Some(&[put, erase][..])).unwrap());
        assert!(masking(&settle, Some(&[Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] })][..])).unwrap());
        assert_eq!(masking(&settle, None).unwrap_err().code, "rtdb/log-settle-unclassified");
        assert!(!masking(&Record::Refuse { tx_lsn: 1 }, None).unwrap());
    }

    #[test]
    fn a_tail_of_flushes_and_a_history_window_narrowing_leaves_an_older_committed_head_serving_and_an_applied_notice_does_not() {
        let committed = 10;
        let last_masking = |tail: &[Record]| (committed + 1..).zip(tail)
            .filter(|(_, record)| masking(record, None).unwrap())
            .map(|(at, _)| at)
            .last()
            .unwrap_or(committed - 1);
        let floor_raises = [Record::HistoryWindow { micros: 1 }, Record::FlushCut { tx_lsn: 11, seal: [0; rtdb_format::db_log::BATCH_SEAL_BYTES] }, root_publish()];
        let head = QuorumHead { head: committed + 3, last_masking: last_masking(&floor_raises) };
        assert!(head.agrees_through(committed).unwrap());

        let tail = [Record::HistoryWindow { micros: 1 }, Record::Restored { cap: 4, position: 3, at: 10, root: [1; 32], kept: None }];
        let head = QuorumHead { head: committed + 2, last_masking: last_masking(&tail) };
        assert!(!head.agrees_through(committed).unwrap());
    }

    fn root_publish() -> Record {
        Record::RootPublish(rtdb_types::kernel::RootPublish {
            through: rtdb_types::kernel::Pos(1), root: [1; 32], codec: 0, chain: [2; 32], fold: [3; 32],
            t_through: rtdb_types::Timestamp(4),
        })
    }

    #[test]
    fn an_entry_carries_its_writer_epoch_ahead_of_the_record() {
        let encoded = encode_entry(7, &[], b"record");
        assert_eq!(decode_entry(&encoded).unwrap(), (7, Vec::new(), &b"record"[..]));
        assert!(decode_entry(&encoded[..7]).is_err());
    }

    #[test]
    fn an_entry_folds_each_witnessed_interval_with_its_position_and_acks_into_its_header() {
        use rtdb_logkeeper::log::{KeeperId, TimeWitness};
        let witnessed = vec![
            crate::FoldedWitness { through: Lsn(3), witness: TimeWitness { lo: 700, hi: 1_000, acks: vec![(KeeperId(1), 1_000), (KeeperId(2), 700)] } },
            crate::FoldedWitness { through: Lsn(5), witness: TimeWitness { lo: 1_100, hi: 1_100, acks: vec![(KeeperId(3), 1_100)] } },
        ];
        let encoded = encode_entry(7, &witnessed, b"record");
        assert_eq!(decode_entry(&encoded).unwrap(), (7, witnessed, &b"record"[..]));
        assert!(decode_entry(&encoded[..20]).is_err());
    }
}

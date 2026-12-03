//! The database's journal: the segments of its log a writer's seat names (SPEC r4 §2).
//! Authority over the log is the segment the writer's own head CAS installed; a seal fences the segment's appends and
//! trims, so nothing here checks it again.

use std::sync::Arc;

use rtdb_crypt::Context;
use rtdb_format::journal::{GrantAnchor, Record};
use rtdb_index::fold_meta::FoldMetaEffect;
use rtdb_stream_journal::{
    Epoch, JournalError, Lsn, Page, Record as JournalRecord, Result as JournalResult, StreamId,
};
use rtdb_tx::transact::{Effect, TransactionRecord};
use rtdb_store::DatabaseKeys;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

const PAGE_SIZE: usize = 128;
/// The most records and bytes one `append` carries.
const APPEND_RECORDS: usize = 4096;
const APPEND_BYTES: usize = 4 * 1024 * 1024;
mod record_frame;
pub(crate) mod replay_order;
use record_frame::{COMPRESSED_RECORD_HEADER, Frame, MAX_DECODED_RECORD_BYTES};

pub(crate) fn retained_charge(payload_len: usize) -> u64 {
    payload_len.max(1) as u64
}

#[derive(Clone)]
pub(crate) struct Stream {
    pub(crate) database: Uuid,
    pub(crate) id: StreamId,
    pub(crate) keys: DatabaseKeys,
    tail: Arc<TailPoll>,
    /// The segment this residence writes, once it observed its own head CAS install it (SPEC r4 §2.3).
    seat: Option<Seat>,
}

/// A writer's segment, the only one its appends go to, and the fenced segments before it that hold the records above
/// the root it opened from, oldest first.
#[derive(Clone)]
pub(crate) struct Seat {
    pub(crate) log: Arc<dyn rtdb_stream_journal::log::Log>,
    pub(crate) segment: rtdb_stream_journal::log::SegmentRef,
    pub(crate) tail: Vec<rtdb_stream_journal::log::SegmentRef>,
    /// The writer's entries carry it; a fenced segment reads as a successor's promise above it.
    pub(crate) epoch: Epoch,
    /// Takes each append's witnessed interval, and gives it to the next entry this writer seals.
    pub(crate) witnessed: Arc<crate::WitnessedTime>,
}

/// The log's linearizable head as a seated residence reads it: its segment's `query`.
#[derive(Clone, Debug)]
pub(crate) struct StreamHead {
    pub(crate) head: Lsn,
    pub(crate) last_masking: Lsn,
    pub(crate) ended: bool,
    pub(crate) released: bool,
    /// The writer epoch this residence holds the log under, if it holds it.
    holder: Option<Epoch>,
}

impl StreamHead {
    /// This residence writes the unfenced segment of a live log at `epoch`.
    pub(crate) fn holds(&self, epoch: Epoch) -> bool {
        !self.ended && !self.released && self.holder == Some(epoch)
    }
}

/// A trim through one committed `Announce` that keeps a newer committed `Announce` as the replay root, whose root
/// object is durably written and covers the trim: every trimmed position is in a root that a committed `Announce`
/// names, which a keeper's `Feed::History { floor }` relies on.
pub(crate) struct CertifiedAnnounce {
    stream_id: StreamId,
    through: Lsn,
}

/// One journal long poll shared by every waiter of a stream: the first waiter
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

pub(crate) struct Entry {
    pub(crate) epoch: Epoch,
    pub(crate) generation: u64,
    pub(crate) record: Record,
    /// The interval the keepers witnessed at an earlier append, folded into this entry's signed header: read on
    /// decode, and set on encode to what the seat folded.
    pub(crate) witnessed: Vec<crate::FoldedWitness>,
}

impl Stream {
    pub(crate) fn new(database: Uuid, id: StreamId, keys: DatabaseKeys) -> Self {
        Self { database, id, keys, tail: Arc::default(), seat: None }
    }

    /// This stream with its appends going to `seat`'s segment.
    pub(crate) fn seated(&self, seat: Seat) -> Self {
        Self { seat: Some(seat), ..self.clone() }
    }

    pub(crate) fn seat(&self) -> Option<&Seat> { self.seat.as_ref() }

    /// The oldest epoch the seated writer's segment still holds an untrimmed record of (Q20); `None` without a seat.
    pub(crate) fn oldest_epoch_held(&self) -> Option<u32> {
        self.seat.as_ref().and_then(|seat| seat.log.oldest_epoch_held(seat.segment.id))
    }

    /// The seat a page, an append or a trim goes through: a residence with none reads only what storage holds.
    fn seated_on(&self) -> JournalResult<&Seat> {
        self.seat.as_ref().ok_or(JournalError::Unavailable)
    }

    /// The cell's limits the seat's log names: none without a seat, or on a log given none.
    fn log_limits(&self) -> Option<rtdb_stream_journal::log::LogLimits> {
        self.seat.as_ref().and_then(|seat| seat.log.limits())
    }

    /// How long a silent writer may go on acting before another node's fence is admitted: the cell's `q`, or 0 when
    /// the log names no limits.
    pub(crate) fn quiet_micros(&self) -> u64 {
        self.log_limits().map_or(0, |limits| limits.quiet_ms.saturating_mul(1000))
    }

    /// The largest record the log names for funded envelopes to fit under.
    pub(crate) fn max_record_bytes(&self) -> Option<usize> {
        self.log_limits().and_then(|limits| usize::try_from(limits.max_record_bytes).ok())
    }

    /// The retained bytes the log lets one database hold.
    pub(crate) fn quota_bytes(&self) -> Option<u64> {
        self.log_limits().map(|limits| limits.quota_bytes)
    }

    /// The application journal a timed Store append is checked against.
    pub(crate) fn journal(&self) -> Option<rtdb_stream_journal::JournalId> {
        self.log_limits().map(|limits| limits.journal)
    }

    /// The cell's limits a funded write, a timed Store append or a key rotation is decided under. Each must be set:
    /// none runs without a record cap, a quota, the writer silence `q` and the application journal.
    pub(crate) fn cell_limits(&self) -> Result<CellLimits> {
        match (self.max_record_bytes(), self.quota_bytes(), self.journal(), self.quiet_micros()) {
            (Some(max_record_bytes), Some(quota_bytes), Some(journal), quiet_micros) if quiet_micros > 0 => {
                Ok(CellLimits { max_record_bytes, quota_bytes, quiet_micros, journal })
            }
            _ => Err(cell_limits_unset()),
        }
    }

    /// Creates the first key generation; idempotent, so every residence of the incarnation runs it.
    pub(crate) async fn create_keys(&self) -> Result<()> {
        self.keys.create(1).await
    }

    /// The linearizable head.
    pub(crate) async fn head(&self) -> JournalResult<Lsn> {
        self.head_lin().await.map(|head| head.head)
    }

    /// Seated, the head is the writer's segment's `query`: its committed end, and the writer's own while it is
    /// unfenced.
    pub(crate) async fn head_lin(&self) -> JournalResult<StreamHead> {
        let seat = self.seated_on()?;
        let query = seat.log.query(&seat.segment).await.map_err(|error| log_error(error, seat.epoch))?;
        Ok(StreamHead {
            head: query.commit,
            last_masking: query.last_masking.min(query.commit),
            ended: false,
            released: query.fenced,
            holder: (!query.fenced).then_some(seat.epoch),
        })
    }

    pub(crate) async fn read(&self, from: Lsn) -> JournalResult<Page> {
        self.page(from, PAGE_SIZE).await
    }

    pub(crate) async fn read_record(&self, at: Lsn) -> JournalResult<Page> {
        self.page(at, 1).await
    }

    async fn page(&self, from: Lsn, limit: usize) -> JournalResult<Page> {
        let seat = self.seated_on()?;
        // The writer is the only trimmer and a trim refuses a read below it, so the oldest segment's base is the floor a
        // page reports.
        let floor = seat.tail.first().unwrap_or(&seat.segment).genesis.base;
        let segments: Vec<_> = std::iter::once(&seat.segment).chain(seat.tail.iter().rev()).collect();
        for (newer, segment) in segments.iter().enumerate() {
            if from < segment.genesis.base {
                continue;
            }
            let page = match seat.log.read(segment, from, limit).await {
                Ok(page) => page,
                // A trim drops a tail segment it passes whole.
                Err(rtdb_stream_journal::log::LogError::NotFound) if newer > 0 => {
                    return Err(JournalError::Trimmed { floor: segments[newer - 1].genesis.base });
                }
                // Gone with a forgotten epoch key, so below a root: a reader falls back to it as below a trim.
                Err(rtdb_stream_journal::log::LogError::Punctured) => {
                    return Err(JournalError::Trimmed { floor: Lsn(from.0.saturating_add(1)) });
                }
                Err(error) => return Err(log_error(error, seat.epoch)),
            };
            let records = page.records.into_iter().map(|(at, record)| (at, record.bytes)).collect();
            return Ok(Page { floor, head: page.committed, ended: false, records });
        }
        Err(JournalError::Trimmed { floor })
    }

    /// Waits until `until` for a committed record after `applied`, sharing one
    /// journal long poll among this stream's concurrent waiters.
    pub(crate) async fn wait_after(&self, applied: Lsn, until: tokio::time::Instant) -> Result<()> {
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
            Err(JournalError::Trimmed { .. }) => Ok(true),
            Err(error) => Err(journal_error(error)),
        }
    }

    /// Certifies a trim through the `Announce` at `through` that keeps the newer `Announce` at `root` retained, where
    /// the committed `Announce` at `root` names `durable`, read back from the store, and `durable` covers `through`.
    pub(crate) async fn certify_announce(&self, through: Lsn, root: Lsn, minimum_head: Lsn, durable: &crate::multi::roots::DurableRoot)
        -> Result<CertifiedAnnounce>
    {
        let invalid = || Anomaly::fault("rtdb/announce-trim-proof", "The trim does not name two committed announcements");
        if through >= root || root > minimum_head || through > durable.through() {
            return Err(invalid());
        }
        for at in [through, root] {
            let page = self.page(at, 1).await.map_err(journal_error)?;
            if page.head < minimum_head {
                return Err(journal_error(JournalError::Unavailable));
            }
            let [(read, bytes)] = page.records.as_slice() else { return Err(invalid()); };
            let Record::Announce(announce) = self.decode(at, bytes).await?.record else { return Err(invalid()) };
            if *read != at || page.floor > at || (at == root && announce != *durable.announce()) {
                return Err(invalid());
            }
        }
        Ok(CertifiedAnnounce { stream_id: self.id, through })
    }

    /// Discards records through the certified position, under the tenure at `epoch`.
    pub(crate) async fn trim(&self, epoch: Epoch, certified: CertifiedAnnounce) -> JournalResult<()> {
        if certified.stream_id != self.id {
            return Err(JournalError::Corrupted);
        }
        let seat = self.seated_on()?;
        seat.log.trim(&seat.segment, certified.through).await.map_err(|error| log_error(error, epoch))?;
        let bases = seat.tail.iter().skip(1).chain(std::iter::once(&seat.segment)).map(|segment| segment.genesis.base);
        for (segment, next) in seat.tail.iter().zip(bases) {
            if next.0.saturating_sub(1) <= certified.through.0 {
                match seat.log.drop_segment(segment).await {
                    // The head's predecessor chain still reaches it, and so every newer tail segment: a later seal
                    // onto a root lets them go.
                    Err(rtdb_stream_journal::log::LogError::Needed { .. }) => break,
                    dropped => dropped.map_err(|error| log_error(error, epoch))?,
                }
            }
        }
        Ok(())
    }

    /// `settled` is what a `Settle` takes hold of: the timed transaction's effects, which the record doesn't name.
    /// A seated writer's entry folds its seat's unfolded witness, which `entry` takes too, so the writer applies the
    /// same witness replay will.
    pub(crate) async fn encode(&self, lsn: Lsn, entry: &mut Entry, settled: Option<&[Effect]>) -> Result<JournalRecord> {
        let record = pack_record(&entry.record)?;
        entry.witnessed = self.seat.as_ref().map(|seat| seat.witnessed.unfolded(lsn)).unwrap_or_default();
        let plaintext = encode_entry(entry.epoch.0, &entry.witnessed, &record);
        let context = Context::Journal { lsn: lsn.0 };
        let bytes = self.keys.seal(entry.generation, context, &plaintext).await?.into();
        Ok(JournalRecord { bytes, masking: masking(&entry.record, settled)? })
    }

    pub(crate) async fn decode(&self, lsn: Lsn, bytes: &[u8]) -> Result<Entry> {
        let context = Context::Journal { lsn: lsn.0 };
        let plaintext = self.keys.open(context, bytes).await?;
        let (epoch, witnessed, record) = decode_entry(&plaintext.bytes)?;
        Ok(Entry { epoch: Epoch(epoch), generation: plaintext.generation.generation, record: unpack_record(record)?, witnessed })
    }

    pub(crate) async fn decode_charged(&self, lsn: Lsn, bytes: &[u8]) -> Result<(Entry, u64)> {
        Ok((self.decode(lsn, bytes).await?, retained_charge(bytes.len())))
    }

    /// The one append path: `append(epoch, at, records)` with `at` the position after the acknowledged head.
    /// A group is split only at the journal's record and byte limits. An error may leave a committed prefix: the
    /// caller reads the head, then resends the identical remainder or withdraws.
    pub(crate) async fn append(&self, epoch: Epoch, records: Vec<(Lsn, JournalRecord)>) -> JournalResult<Lsn> {
        self.append_witnessed(epoch, records).await.map(|(head, _)| head)
    }

    /// As `append`, with the interval the keepers witnessed at it: across its groups, the least `lo` and the greatest
    /// `hi`, so `hi` bounds the instant the last of them was acknowledged.
    pub(crate) async fn append_witnessed(
        &self, epoch: Epoch, records: Vec<(Lsn, JournalRecord)>,
    ) -> JournalResult<(Lsn, Option<rtdb_stream_journal::log::TimeWitness>)> {
        let mut witnessed: Option<rtdb_stream_journal::log::TimeWitness> = None;
        let seat = self.seated_on()?;
        let first = records.first().ok_or(JournalError::Unavailable)?.0;
        for (index, (lsn, record)) in records.iter().enumerate() {
            if first.0.checked_add(index as u64) != Some(lsn.0) {
                return Err(JournalError::Unavailable);
            }
            if record.bytes.len() > APPEND_BYTES {
                return Err(JournalError::TooLarge { max: APPEND_BYTES });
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
            let appended = seat.log.append(&seat.segment, at, group).await.map_err(|error| log_error(error, epoch))?;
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
                return Err(JournalError::Unavailable);
            }
        }
        Ok((head, witnessed))
    }
}

/// A seated append's refusal as the journal reports it: a fenced segment is a successor's promise above `epoch`, and an
/// expired one, which accepted nothing, reads the same, since its writer self-seals either way.
fn log_error(error: rtdb_stream_journal::log::LogError, epoch: Epoch) -> JournalError {
    use rtdb_stream_journal::log::LogError;
    match error {
        LogError::Fenced | LogError::Expired => JournalError::Fenced { current: Epoch(epoch.0.saturating_add(1)), tenure: rtdb_stream_journal::Tenure::Writer },
        LogError::Gap { accepted } => JournalError::Conflict { head: accepted },
        LogError::NotWriter | LogError::NotInScope => JournalError::Unauthorized,
        LogError::Ended => JournalError::Ended { size: Lsn(0) },
        LogError::NotFound => JournalError::NotFound,
        LogError::Trimmed { floor } => JournalError::Trimmed { floor },
        // A read maps it in `page`, which knows the position; no other call meets it.
        LogError::Punctured => JournalError::Unavailable,
        LogError::TooLarge { max } => JournalError::TooLarge { max },
        LogError::Full => JournalError::Full,
        LogError::Corrupted => JournalError::Corrupted,
        LogError::NotSilent { .. }
        | LogError::FormatUnsupported
        | LogError::Moved { .. }
        | LogError::TailBeyondRoot { .. }
        | LogError::RootBeyondTail { .. }
        | LogError::UnprovenLoss
        | LogError::StaleRoot { .. }
        | LogError::ChainMismatch { .. }
        | LogError::InvalidFence
        | LogError::Exists
        | LogError::NotFenced
        | LogError::Needed { .. }
        | LogError::Busy
        | LogError::Unavailable => JournalError::Unavailable,
    }
}

/// The plaintext of a journal entry: the writer epoch, the count of folded witnesses and each one's `through`, `lo`, `hi`, ack count and each ack's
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
    use rtdb_stream_journal::log::{KeeperId, TimeWitness};
    let malformed = || Anomaly::fault("rtdb/journal-entry", "A journal entry's header is malformed");
    let (epoch, rest) = bytes.split_first_chunk::<8>()
        .ok_or_else(|| Anomaly::fault("rtdb/journal-entry", "A journal entry has no writer epoch"))?;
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
        return Err(journal_error(JournalError::TooLarge { max: MAX_DECODED_RECORD_BYTES }));
    }
    let compressed = zstd::bulk::compress(&bytes, 1)
        .map_err(|error| Anomaly::fault("rtdb/journal-record-compression", error.to_string()))?;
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
    let invalid = || Anomaly::fault("rtdb/journal-record-compression", "Invalid compressed journal record");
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
/// transfers, a key it destroys (CONTRACT §5a). A reader may serve such a cut from a head behind the journal only
/// while no masking record lies between that head and the journal's.
/// A floor raise is not masking: it leaves the versions at a cut as they were, and only makes the cut refusable.
/// A `Settle` is classified by `settled`, the effects it takes hold of, which only its writer knows.
pub(crate) fn masking(record: &Record, settled: Option<&[Effect]>) -> Result<bool> {
    let settles = || settled.map(|effects| effects.iter().any(effect_masks)).ok_or_else(unclassified_settle);
    Ok(match record {
        Record::Tx { payload, .. } => match TransactionRecord::decode(payload)? {
            TransactionRecord::Tx(tx) => tx.effects().iter().any(effect_masks),
            TransactionRecord::Settle { .. } => settles()?,
            TransactionRecord::Refuse { .. } => false,
        },
        Record::Settle { .. } => settles()?,
        Record::Refuse { .. } => false,
        Record::NoticeApplied { .. } => true,
        // The unarmed record only persists the observed deadline; arming it schedules the generation's destruction.
        Record::KeyRetirement { armed, .. } => *armed,
        // The anchor doesn't fix the condemnation: one appended for a clean pass that a live name refused is reused,
        // without a new record, by a later pass that destroys at the erasure deadline whatever still names the key.
        Record::GrantAnchor(GrantAnchor::Issued { .. }) => true,
        Record::GrantAnchor(GrantAnchor::Settled { .. }) => false,
        Record::HistoryWindow { .. } | Record::StorePurgeFloor { .. } | Record::StorePurgeReclaim { .. } => false,
        Record::FormatFloor { .. } => false,
        Record::Announce(_) | Record::Publish(_) | Record::Removed { .. } | Record::FlushCut { .. } => false,
        Record::KeyRotate { .. } => false,
        Record::Pin(_) | Record::Unpin { .. } | Record::Hold(_) | Record::Unhold { .. } | Record::StoreHold { .. } => false,
        Record::Fork { .. } | Record::ForkReleased { .. } | Record::Forked { .. } | Record::ForkMaterialized { .. } => false,
        Record::HistoryPin { .. } | Record::HistoryPinReleased { .. } => false,
        // A restore hides every version above its time from the cuts it reaches back over.
        Record::Restored { .. } => true,
        Record::Lease { .. } | Record::WriterRelease { .. } | Record::HoldingRelease { .. }
        | Record::DeploymentRetirement { .. } | Record::Commissioned | Record::Beacon => false,
    })
}

fn unclassified_settle() -> Anomaly {
    Anomaly::fault("rtdb/journal-settle-unclassified", "A Settle is appended without the effects it settles")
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
        FoldMetaEffect::NoticeApplied { .. } | FoldMetaEffect::GrantIssued { .. } => true,
        FoldMetaEffect::CustodyRelease(_) => false,
        FoldMetaEffect::ReclaimStoreHistory { .. } | FoldMetaEffect::SetHistoryWindow { .. } => false,
        FoldMetaEffect::AttachDatabase { .. } | FoldMetaEffect::DetachDatabase { .. } | FoldMetaEffect::GrantSettled { .. } => false,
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
    }
}

pub(crate) fn next(lsn: Lsn) -> Result<Lsn> {
    replay_order::following(lsn.0)
        .map(Lsn)
        .ok_or_else(|| Anomaly::fault("rtdb/journal-exhausted", "The journal has no next position"))
}

/// The journal moved backwards: its head is below what this process applied,
/// or a position it applied holds a different record. A journal never
/// rewinds, so nothing here repairs it: the caller withdraws its writer and
/// refuses until an operator investigates.
/// The cell's limits, all set: what a funded write or a timed Store append needs from its log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CellLimits {
    pub(crate) max_record_bytes: usize,
    pub(crate) quota_bytes: u64,
    pub(crate) quiet_micros: u64,
    pub(crate) journal: rtdb_stream_journal::JournalId,
}

pub(crate) const CELL_LIMITS_UNSET: &str = "rtdb/cell-limits-unset";

pub(crate) fn cell_limits_unset() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, CELL_LIMITS_UNSET,
        "The log names no cell limits (record cap, quota, writer silence and journal); funded writes, timed Store appends and key rotations wait for them")
}

pub(crate) fn journal_regressed(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb/journal-regressed", format!("The journal regressed: {detail}"))
}

/// The journal ends at `head`, below the `applied` position this process
/// already replayed.
pub(crate) fn journal_head_regressed(head: Lsn, applied: Lsn) -> Anomaly {
    journal_regressed(format!("it ends at {} but this process applied through {}", head.0, applied.0))
}

/// The journal holds a different record at `at` than the one this process
/// applied there.
pub(crate) fn journal_record_regressed(at: Lsn) -> Anomaly {
    journal_regressed(format!("position {} holds a different record than the one this process applied", at.0))
}

pub(crate) fn journal_error(error: JournalError) -> Anomaly {
    let (category, code) = match error {
        JournalError::Fenced { .. } | JournalError::Unauthorized => {
            (AnomalyCategory::Unavailable, "rtdb/writer-fenced")
        }
        JournalError::Ended { .. } => (AnomalyCategory::NotFound, "rtdb/database-ended"),
        JournalError::Conflict { .. } => (AnomalyCategory::Conflict, "rtdb/journal-conflict"),
        JournalError::Trimmed { .. } => (AnomalyCategory::NotFound, "rtdb/cursor-expired"),
        JournalError::TooLarge { .. } => {
            (AnomalyCategory::Incorrect, "rtdb/journal-record-too-large")
        }
        JournalError::Full => (AnomalyCategory::Busy, "rtdb/journal-full"),
        JournalError::NotFound => (AnomalyCategory::NotFound, "rtdb/unknown-database"),
        JournalError::Unavailable => (AnomalyCategory::Unavailable, "rtdb/journal-unavailable"),
        JournalError::Corrupted => (AnomalyCategory::Fault, "rtdb/journal-corrupted"),
    };
    let anomaly = Anomaly::new(category, code, error.to_string());
    if matches!(error, JournalError::TooLarge { .. }) { anomaly.with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded) } else { anomaly }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_regressed_journal_is_one_fault() {
        let shortened = journal_head_regressed(Lsn(41), Lsn(50));
        assert_eq!(shortened.code, "rtdb/journal-regressed");
        assert!(shortened.message.unwrap().contains("ends at 41"));
        let rewritten = journal_record_regressed(Lsn(50));
        assert_eq!(rewritten.code, "rtdb/journal-regressed");
        assert!(rewritten.message.unwrap().contains("position 50"));
    }

    #[test]
    fn compressed_journal_record_requires_a_bounded_exact_expanded_length() {
        let record = Record::Tx { payload: vec![42; APPEND_BYTES], objects: vec![] };
        let mut frame = pack_record(&record).unwrap();
        let start = COMPRESSED_RECORD_HEADER.len();
        frame[start..start + 4].copy_from_slice(&((MAX_DECODED_RECORD_BYTES + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code, "rtdb/journal-record-compression");
        frame[start..start + 4].copy_from_slice(&((record.encode().unwrap().len() + 1) as u32).to_be_bytes());
        assert_eq!(unpack_record(&frame).unwrap_err().code, "rtdb/journal-record-compression");
    }

    #[test]
    fn erases_custody_revocations_and_key_destructions_mask_older_cuts_and_row_writes_and_floor_raises_do_not() {
        use rtdb_types::{EntityId, Interval, TableRef};
        let table = TableRef::new("public", "notes");
        let id = EntityId::Integer(1);

        assert!(effect_masks(&Effect::Erase { table: table.clone(), id: id.clone() }));
        assert!(effect_masks(&Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] })));
        assert!(effect_masks(&Effect::Meta(FoldMetaEffect::NoticeApplied {
            ancestor: [6; 16], position: 7, erase_by: rtdb_types::Timestamp(8),
        })));
        assert!(!effect_masks(&Effect::Delete { table, id, valid: Interval::ALL }));
        assert!(!effect_masks(&Effect::Meta(FoldMetaEffect::CreateCustodyGroup { group: [5; 16] })));
        for change in [FoldMetaEffect::SetHistoryWindow { micros: 5 }, FoldMetaEffect::ReclaimStoreHistory { keep_from: 5 },
            FoldMetaEffect::ExpireStoreHolds { lower: 5 }]
        {
            assert!(!effect_masks(&Effect::Meta(change.clone())), "{change:?}");
        }

        let retirement = |armed| Record::KeyRetirement { generation: 2, rotation_lsn: 3, observed_at: 4, unreadable_by: Some(5), armed };
        for record in [retirement(true),
            Record::NoticeApplied { ancestor: Uuid::from_u128(6), position: 7, erase_by: 8 },
            Record::GrantAnchor(GrantAnchor::Issued { ledger: "keys".into(), key: rtdb_format::journal::GrantKey { domain: [9; 32], generation: 2 }, digest: [1; 32] })]
        {
            assert!(masking(&record, None).unwrap(), "{record:?}");
        }
        for record in [Record::FlushCut { tx_lsn: 1 }, Record::Refuse { tx_lsn: 1 }, Record::KeyRotate { generation: 2, at: 3 },
            Record::Removed { names: Vec::new() }, announce(), retirement(false), Record::HistoryWindow { micros: 5 },
            Record::FormatFloor { version: 2 }, Record::GrantAnchor(GrantAnchor::Settled { digest: [1; 32] })]
        {
            assert!(!masking(&record, None).unwrap(), "{record:?}");
        }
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
        assert_eq!(masking(&settle, None).unwrap_err().code, "rtdb/journal-settle-unclassified");
        assert!(!masking(&Record::Refuse { tx_lsn: 1 }, None).unwrap());
    }

    #[test]
    fn a_grant_anchor_masks_whichever_condemnation_destroys_under_it() {
        let key = rtdb_format::journal::GrantKey { domain: [9; 32], generation: 2 };
        for ledger in ["domain", "database"] {
            let issued = Record::GrantAnchor(GrantAnchor::Issued { ledger: ledger.into(), key, digest: [1; 32] });
            assert!(masking(&issued, None).unwrap(), "{issued:?}");
        }
        assert!(effect_masks(&Effect::Meta(FoldMetaEffect::from(&GrantAnchor::Issued { ledger: "domain".into(), key, digest: [1; 32] }))));
    }

    #[test]
    fn a_tail_of_flushes_and_a_history_window_narrowing_leaves_an_older_committed_head_serving_and_an_applied_notice_does_not() {
        let committed = 10;
        let last_masking = |tail: &[Record]| (committed + 1..).zip(tail)
            .filter(|(_, record)| masking(record, None).unwrap())
            .map(|(at, _)| at)
            .last()
            .unwrap_or(committed - 1);
        let floor_raises = [Record::HistoryWindow { micros: 1 }, Record::FlushCut { tx_lsn: 11 }, announce()];
        let head = crate::multi::QuorumHead { head: committed + 3, last_masking: last_masking(&floor_raises) };
        assert!(head.agrees_through(committed).unwrap());

        let tail = [Record::HistoryWindow { micros: 1 }, Record::NoticeApplied { ancestor: Uuid::from_u128(6), position: 7, erase_by: 8 }];
        let head = crate::multi::QuorumHead { head: committed + 2, last_masking: last_masking(&tail) };
        assert!(!head.agrees_through(committed).unwrap());
    }

    fn announce() -> Record {
        Record::Announce(rtdb_types::kernel::Announce {
            through: rtdb_types::kernel::Pos(1), root: [1; 32], codec: 0, keys: Vec::new(), chain: [2; 32], fold: [3; 32],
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
        use rtdb_stream_journal::log::{KeeperId, TimeWitness};
        let witnessed = vec![
            crate::FoldedWitness { through: Lsn(3), witness: TimeWitness { lo: 700, hi: 1_000, acks: vec![(KeeperId(1), 1_000), (KeeperId(2), 700)] } },
            crate::FoldedWitness { through: Lsn(5), witness: TimeWitness { lo: 1_100, hi: 1_100, acks: vec![(KeeperId(3), 1_100)] } },
        ];
        let encoded = encode_entry(7, &witnessed, b"record");
        assert_eq!(decode_entry(&encoded).unwrap(), (7, witnessed, &b"record"[..]));
        assert!(decode_entry(&encoded[..20]).is_err());
    }
}

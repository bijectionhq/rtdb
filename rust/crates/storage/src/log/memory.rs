use super::{AppendBuffer, AppendMode, AppendReceipt, AppendTimestampSource, GuardedAppend, LOG_RECORD_OVERHEAD_BYTES, LocalLogAttachment, Log, LogMetadata, LogOffset, LogRecord, LogReplayTail, LogTail, Progress, ReplayHead, SuppliedTimestamp, await_tip};
use crate::{Error, Result, object_store::ReadReservation};
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_types::Timestamp;
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

const MAXIMUM_POLL_RECORDS: usize = 1024;
const DEFAULT_MAXIMUM_POLL_PAYLOAD_BYTES: usize = 128 * 1024 * 1024;

struct Records {
    first: i64,
    next: i64,
    values: VecDeque<LogRecord>,
}

impl Records {
    fn range(&self, from: i64, to: i64) -> Result<impl Iterator<Item = &LogRecord> + '_> {
        if from < self.first || from > self.next {
            return Err(Error::UnavailableLogRange { requested: from, first_retained: self.first });
        }
        Ok(self.values.iter().skip((from - self.first) as usize)
            .take_while(move |record| record.metadata.offset.0 < to))
    }

    fn replay_record(&self, offset: i64) -> Result<&LogRecord> {
        self.range(offset, i64::MAX)?.next().ok_or(Error::UnavailableLogRange { requested: offset, first_retained: self.first })
    }
}

struct Shared {
    records: Mutex<Records>,
    progress: Progress,
    maximum_message_bytes: usize,
    timestamps: Arc<dyn AppendTimestampSource>,
    retained: Option<Arc<Semaphore>>,
}

pub struct MemoryLog { shared: Arc<Shared> }

impl MemoryLog {
    pub fn new(maximum_message_bytes: usize) -> Self {
        Self::with_timestamp_source(maximum_message_bytes, Arc::new(SuppliedTimestamp))
    }

    pub fn with_timestamp_source(maximum_message_bytes: usize, timestamps: Arc<dyn AppendTimestampSource>) -> Self {
        Self::empty(maximum_message_bytes, LogOffset(0), timestamps, None)
    }

    /// An empty log whose first record takes offset `next`, for a log that continues positions a previous owner assigned.
    pub fn starting_at(maximum_message_bytes: usize, next: LogOffset) -> Self {
        Self::empty(maximum_message_bytes, next, Arc::new(SuppliedTimestamp), None)
    }

    pub fn bounded_starting_at(maximum_message_bytes: usize, next: LogOffset, maximum_retained_bytes: usize) -> Self {
        let retained = Arc::new(Semaphore::new(maximum_retained_bytes.min(Semaphore::MAX_PERMITS)));
        Self::empty(maximum_message_bytes, next, Arc::new(SuppliedTimestamp), Some(retained))
    }

    fn empty(maximum_message_bytes: usize, next: LogOffset, timestamps: Arc<dyn AppendTimestampSource>, retained: Option<Arc<Semaphore>>) -> Self {
        let next = next.0.max(0);
        Self { shared: Arc::new(Shared {
            records: Mutex::new(Records { first: next, next, values: VecDeque::new() }),
            progress: Progress::new(LogOffset(next - 1)), maximum_message_bytes, timestamps, retained,
        }) }
    }

    /// The offset of the oldest record still retained.
    pub fn first_retained(&self) -> LogOffset { LogOffset(self.shared.records.lock().first) }

    /// The caller must retain every record at and above the last recoverable block boundary.
    pub fn truncate_before(&self, boundary: LogOffset) -> Result<()> {
        let mut records = self.shared.records.lock();
        if boundary.0 < records.first || boundary.0 > records.next {
            return Err(Error::UnavailableLogRange { requested: boundary.0, first_retained: records.first });
        }
        while records.first < boundary.0 { records.values.pop_front(); records.first += 1; }
        Ok(())
    }

    pub(super) fn release_local_attachments(&self, from: LogOffset, through: LogOffset) {
        let mut records = self.shared.records.lock();
        let first = records.first;
        let from = from.0.max(first).min(records.next);
        let to = through.0.saturating_add(1).max(from).min(records.next);
        for (index, record) in records.values.range_mut((from - first) as usize..(to - first) as usize).enumerate() {
            debug_assert_eq!(record.metadata.offset.0, from + index as i64);
            record.local_attachment = None;
        }
    }

    pub fn close(&self) {
        let _records = self.shared.records.lock();
        self.shared.progress.close();
    }

    fn enqueue_at(&self, length: usize, attachment: Option<LocalLogAttachment>, take: impl FnOnce() -> Bytes, sample: impl FnOnce(&[u8]) -> Result<Timestamp>) -> Result<AppendReceipt> {
        let charged = length.saturating_add(attachment.as_ref().map_or(0, |attachment| attachment.retained_bytes));
        if charged > self.shared.maximum_message_bytes {
            return Err(Error::MessageTooLarge { size: charged, maximum: self.shared.maximum_message_bytes });
        }
        let mut records = self.shared.records.lock();
        self.shared.progress.latest()?;
        let next = records.next.checked_add(1).ok_or_else(|| Error::Closed("log positions exhausted".into()))?;
        // Release the producer's allocation charge once this log owns the payload.
        let payload = if let Some(retained) = &self.shared.retained {
            let required = charged.saturating_add(LOG_RECORD_OVERHEAD_BYTES);
            let unavailable = || Error::AppendCapacity { required_bytes: required as u64 };
            let charge = u32::try_from(required).map_err(|_| unavailable())?;
            let credit = Arc::clone(retained).try_acquire_many_owned(charge).map_err(|_| unavailable())?;
            Bytes::from_owner(RetainedPayload { bytes: take(), _credit: credit })
        } else {
            take()
        };
        let timestamp = sample(&payload)?;
        let metadata = LogMetadata { offset: LogOffset(records.next), timestamp };
        records.next = next;
        records.values.push_back(LogRecord { local_attachment: attachment, ..LogRecord::new(metadata, payload) });
        self.shared.progress.advance(metadata.offset);
        let (sender, durable) = oneshot::channel();
        let _ = sender.send(Ok(metadata));
        Ok(AppendReceipt::new(durable))
    }
}

struct RetainedPayload {
    bytes: Bytes,
    _credit: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for RetainedPayload {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

fn read(shared: &Shared, from: i64, to: i64) -> Result<Vec<LogRecord>> {
    if to < from { return Err(Error::Task("log range end precedes its start".into())); }
    let records = shared.records.lock();
    let result = records.range(from, to)?.cloned().collect();
    Ok(result)
}

impl MemoryLog {
    pub(super) fn append_owned(&self, payload: Bytes, attachment: Option<LocalLogAttachment>, timestamp: Timestamp) -> Result<AppendReceipt> {
        self.enqueue_at(payload.len(), attachment, || payload, |payload| self.shared.timestamps.timestamp(payload, timestamp))
    }

    fn append_record(&self, payload: Bytes, timestamp: Timestamp) -> Result<AppendReceipt> {
        self.enqueue_at(payload.len(), None, || Bytes::copy_from_slice(&payload), |payload| self.shared.timestamps.timestamp(payload, timestamp))
    }

    fn open_tail(&self, after: LogOffset) -> Result<MemoryTail> {
        let next = after.0.checked_add(1).ok_or_else(|| Error::Closed("log positions exhausted".into()))?;
        read(&self.shared, next, next)?;
        Ok(MemoryTail { shared: self.shared.clone(), after })
    }
}

#[async_trait]
impl super::SharedLog for MemoryLog {
    async fn append(&self, payload: Bytes, timestamp: Timestamp) -> Result<AppendReceipt> {
        self.append_record(payload, timestamp)
    }

    async fn enqueue_stored(&self, payload: Bytes, timestamp: Timestamp) -> Result<super::StoredAppendReceipt> {
        let digest = super::stored_frame_digest(&payload);
        let receipt = self.append_record(payload, timestamp)?;
        Ok(super::StoredAppendReceipt::new(async move {
            let metadata = receipt.durable().await?;
            Ok(super::StoredAppend { metadata, digest })
        }))
    }

    async fn append_stored(&self, payload: Bytes, timestamp: Timestamp) -> rtdb_types::Result<super::StoredAppend> {
        Ok(self.enqueue_stored(payload, timestamp).await?.durable().await?)
    }

    fn latest(&self) -> Result<LogOffset> { self.shared.progress.latest() }

    async fn read_after(&self, after: LogOffset) -> Result<Box<dyn LogReplayTail>> {
        Ok(Box::new(self.open_tail(after)?))
    }
}

#[async_trait]
impl Log for MemoryLog {
    fn shared(&self) -> Option<&dyn super::SharedLog> { Some(self) }
    fn maximum_append_bytes(&self) -> Option<usize> { Some(self.shared.maximum_message_bytes) }
    fn maximum_guarded_append_bytes(&self) -> Option<usize> { self.maximum_append_bytes() }

    async fn enqueue(&self, payload: Bytes, timestamp: Timestamp) -> Result<AppendReceipt> {
        self.append_record(payload, timestamp)
    }

    async fn enqueue_guarded(&self, payload: Bytes, guard: GuardedAppend<'_>) -> Result<AppendReceipt> {
        if guard.journal_before().is_some() {
            return Err(Error::GuardedAppendUnsupported);
        }
        self.enqueue_at(payload.len(), None, || Bytes::copy_from_slice(&payload), |_| guard.sample())
    }

    async fn enqueue_buffer(&self, buffer: &mut AppendBuffer, mode: AppendMode<'_>) -> Result<AppendReceipt> {
        if let AppendMode::Guarded(guard) = &mode
            && guard.journal_before().is_some()
        {
            return Err(Error::GuardedAppendUnsupported);
        }
        self.enqueue_at(buffer.payload().len(), None, || buffer.take_bytes(), |payload| match mode {
            AppendMode::Ordinary(timestamp) | AppendMode::Maintenance(timestamp) => self.shared.timestamps.timestamp(payload, timestamp),
            AppendMode::Guarded(guard) => guard.sample(),
        })
    }

    fn latest(&self) -> Result<LogOffset> { super::SharedLog::latest(self) }

    async fn retained_floor(&self) -> Result<Option<LogOffset>> {
        Ok(Some(LogOffset(self.shared.records.lock().first)))
    }

    async fn trim_before(&self, boundary: LogOffset) -> Result<()> {
        if boundary.0 <= self.first_retained().0 { return Ok(()); }
        self.truncate_before(boundary)
    }

    async fn recovery_tail(&self, after: LogOffset) -> Result<Option<Box<dyn LogTail>>> {
        self.tail(after).await.map(Some)
    }

    async fn tail(&self, after: LogOffset) -> Result<Box<dyn LogTail>> {
        Ok(Box::new(self.open_tail(after)?))
    }

    async fn read_range(&self, from: LogOffset, to: LogOffset) -> Result<Vec<LogRecord>> {
        read(&self.shared, from.0, to.0)
    }

    async fn range(&self, from: LogOffset, to: LogOffset) -> Result<Box<dyn super::LogRange>> {
        if to < from { return Err(Error::Task("log range end precedes its start".into())); }
        let records = self.shared.records.lock();
        if from.0 < records.first { return Err(Error::UnavailableLogRange { requested: from.0, first_retained: records.first }); }
        let end = records.next.min(to.0);
        drop(records);
        Ok(Box::new(MemoryRange { shared: Arc::clone(&self.shared), next: from.0, end }))
    }
}

#[cfg(test)]
#[tokio::test]
async fn arrow_byte_path_memory_log_takes_the_frame_without_retaining_the_producer_charge() {
    use bytes::BytesMut;
    use rtdb_types::MemoryBudget;

    let log = MemoryLog::new(4096);
    let memory = MemoryBudget::new(8192);
    let payload = BytesMut::from(&b"encoded replica payload"[..]);
    let original = payload.as_ptr();
    let mut buffer = AppendBuffer::new(payload, 0, memory.reserve(4096).unwrap());
    log.enqueue_buffer(&mut buffer, AppendMode::Ordinary(Timestamp(1))).await.unwrap().durable().await.unwrap();
    drop(buffer);
    let records = log.read_range(LogOffset(0), LogOffset(1)).await.unwrap();
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(records[0].payload.as_ptr(), original);
    assert_eq!(records[0].payload.as_ref(), b"encoded replica payload");
}

struct MemoryRange { shared: Arc<Shared>, next: i64, end: i64 }
#[async_trait]
impl super::LogRange for MemoryRange {
    fn allocation_bound(&self) -> usize { self.shared.maximum_message_bytes.saturating_add(256) }
    async fn next(&mut self, reservation: crate::object_store::ReadReservation) -> Result<Option<LogRecord>> {
        if reservation.length() < self.allocation_bound() { return Err(Error::Task("log read reservation is too small".into())); }
        if self.next >= self.end { return Ok(None); }
        let record = read(&self.shared, self.next, self.next + 1)?.pop().ok_or_else(|| Error::UnavailableLogRange { requested: self.next, first_retained: self.end })?;
        self.next += 1;
        record.retain(reservation).map(Some)
    }
}

struct MemoryTail { shared: Arc<Shared>, after: LogOffset }

impl MemoryTail {
    async fn poll_with_payload_limit(&mut self, timeout: Duration, payload_limit: usize) -> Result<Vec<LogRecord>> {
        let tip = await_tip(&self.shared.progress, self.after, timeout).await?;
        if tip <= self.after { return Ok(Vec::new()); }
        let payload_limit = payload_limit.max(self.shared.maximum_message_bytes);
        let from = self.after.0 + 1;
        let records = self.shared.records.lock();
        let mut batch = Vec::new();
        let mut payload_bytes = 0usize;
        for record in records.range(from, tip.0 + 1)?.take(MAXIMUM_POLL_RECORDS) {
            let Some(next_bytes) = payload_bytes.checked_add(record.payload.len()).filter(|bytes| *bytes <= payload_limit) else { break; };
            batch.push(record.clone());
            payload_bytes = next_bytes;
        }
        let last = batch.last().ok_or(Error::UnavailableLogRange { requested: from, first_retained: tip.0 })?;
        self.after = last.metadata.offset;
        Ok(batch)
    }
}

#[async_trait]
impl LogTail for MemoryTail {
    async fn poll(&mut self, timeout: Duration) -> Result<Vec<LogRecord>> {
        self.poll_with_payload_limit(timeout, DEFAULT_MAXIMUM_POLL_PAYLOAD_BYTES).await
    }
}

fn replay_head(record: &LogRecord) -> ReplayHead {
    ReplayHead { metadata: record.metadata, payload_len: record.payload.len(), allocation_bound: LOG_RECORD_OVERHEAD_BYTES }
}

#[async_trait]
impl LogReplayTail for MemoryTail {
    async fn poll_head(&mut self, timeout: Duration) -> Result<Option<ReplayHead>> {
        let tip = await_tip(&self.shared.progress, self.after, timeout).await?;
        if tip <= self.after { return Ok(None); }
        let records = self.shared.records.lock();
        self.shared.progress.latest()?;
        Ok(Some(replay_head(records.replay_record(self.after.0 + 1)?)))
    }

    async fn read_head(&mut self, head: ReplayHead, reservation: ReadReservation) -> Result<LogRecord> {
        let records = self.shared.records.lock();
        self.shared.progress.latest()?;
        let record = records.replay_record(self.after.0 + 1)?;
        if replay_head(record) != head {
            return Err(Error::Task("log replay head does not match the next record".into()));
        }
        if reservation.length() < head.allocation_bound {
            return Err(Error::Task("log read reservation is too small".into()));
        }
        let record = record.clone().with_read_reservation(reservation);
        self.after = record.metadata.offset;
        Ok(record)
    }

    async fn read_stored_head(
        &mut self,
        head: ReplayHead,
        reservation: ReadReservation,
    ) -> Result<super::StoredLogRecord> {
        let record = self.read_head(head, reservation).await?;
        let digest = super::stored_frame_digest(&record.payload);
        Ok(super::StoredLogRecord {
            record,
            digest,
            authenticated: None,
        })
    }

    fn read_local_attachment(&mut self, head: ReplayHead) -> Result<Option<LogRecord>> {
        let records = self.shared.records.lock();
        self.shared.progress.latest()?;
        let record = records.replay_record(self.after.0 + 1)?;
        if replay_head(record) != head {
            return Err(Error::Task("log replay head does not match the next record".into()));
        }
        if record.local_attachment.is_none() { return Ok(None); }
        self.after = record.metadata.offset;
        Ok(Some(record.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_staging_clock_cannot_certify_an_original_durable_quorum() {
        let log = MemoryLog::new(1024);
        let clock = || Timestamp(10);
        let cutoff = rtdb_types::TimedJournalCutoff::new(Timestamp(25), [7; 32]).unwrap();
        let timed = GuardedAppend::new(&clock, Timestamp(10), Timestamp(20), Some(cutoff));
        assert!(log.maximum_guarded_append_bytes().is_some());
        assert!(log.maximum_timed_original_append_bytes().is_none());
        assert!(matches!(
            log.enqueue_guarded(Bytes::from_static(b"timed"), timed).await,
            Err(Error::GuardedAppendUnsupported)
        ));
        assert_eq!(log.latest().unwrap(), LogOffset(-1));
        let staged = GuardedAppend::new(&clock, Timestamp(10), Timestamp(20), None);
        let record = log.enqueue_guarded(Bytes::from_static(b"staged"), staged).await.unwrap();
        assert_eq!(record.durable().await.unwrap().offset, LogOffset(0));
    }

    #[tokio::test]
    async fn an_appended_payload_releases_its_producers_charge() {
        let memory = rtdb_types::MemoryBudget::new(1 << 20);
        struct Charged(Vec<u8>, std::sync::Arc<rtdb_types::MemoryReservation>);
        impl AsRef<[u8]> for Charged { fn as_ref(&self) -> &[u8] { &self.0 } }
        let log = MemoryLog::new(1 << 20);
        let payload = Bytes::from_owner(Charged(vec![7; 4096], memory.reserve(8192).unwrap()));
        log.enqueue(payload, Timestamp(1)).await.unwrap().durable().await.unwrap();
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(log.read_range(LogOffset(0), LogOffset(1)).await.unwrap()[0].payload.as_ref(), &[7; 4096][..]);
    }

    #[tokio::test]
    async fn tail_payload_limit_preserves_the_prefix_and_admits_a_maximum_size_record() {
        let log = MemoryLog::new(6);
        let payloads: [&'static [u8]; 5] = [b"abc", b"defg", b"x", b"uvwxyz", b"y"];
        for (offset, &payload) in payloads.iter().enumerate() {
            log.enqueue(Bytes::from_static(payload), Timestamp(offset as i64)).await.unwrap().durable().await.unwrap();
        }
        let mut tail = MemoryTail { shared: Arc::clone(&log.shared), after: LogOffset(-1) };
        for (limit, from, to) in [(7, 0, 2), (5, 2, 3), (5, 3, 4), (5, 4, 5)] {
            let batch = tail.poll_with_payload_limit(Duration::ZERO, limit).await.unwrap();
            let observed: Vec<_> = batch.iter().map(|record| record.payload.as_ref()).collect();
            assert_eq!(observed.as_slice(), &payloads[from..to]);
            assert!(batch.iter().zip(from..to).all(|(record, offset)| record.metadata.offset == LogOffset(offset as i64)));
        }
        assert!(tail.poll_with_payload_limit(Duration::ZERO, 5).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_stored_append_receipt_attests_the_accepted_position() {
        use super::super::SharedLog;

        let log = MemoryLog::starting_at(32, LogOffset(42));
        let first = Bytes::from_static(b"first");
        let second = Bytes::from_static(b"second");
        let a = log.enqueue_stored(first.clone(), Timestamp(3)).await.unwrap();
        let b = log.enqueue_stored(second.clone(), Timestamp(4)).await.unwrap();
        let b = b.durable().await.unwrap();
        let a = a.durable().await.unwrap();
        assert_eq!(a.metadata, LogMetadata { offset: LogOffset(42), timestamp: Timestamp(3) });
        assert_eq!(b.metadata, LogMetadata { offset: LogOffset(43), timestamp: Timestamp(4) });
        assert_eq!(a.digest, super::super::stored_frame_digest(&first));
        assert_eq!(b.digest, super::super::stored_frame_digest(&second));
    }

    #[tokio::test]
    async fn a_stored_append_size_refusal_preserves_the_precharged_payload() {
        let memory = rtdb_types::MemoryBudget::new(1024);
        let charge = memory.reserve(64).unwrap();
        let mut frame = AppendBuffer::new(bytes::BytesMut::from(&b"prefixframe"[..]), 6, charge);
        let short = MemoryLog::new(4);
        assert!(matches!(frame.append_stored(&short, Timestamp(3)).await,
            Err(Error::MessageTooLarge { size: 5, maximum: 4 })));
        assert_eq!(frame.payload(), b"frame");
        assert_eq!(short.latest().unwrap(), LogOffset(-1));

        let log = MemoryLog::new(5);
        let accepted = frame.append_stored(&log, Timestamp(4)).await.unwrap();
        let written = accepted.durable().await.unwrap();
        assert_eq!(written.metadata.offset, LogOffset(0));
        assert_eq!(written.digest, super::super::stored_frame_digest(b"frame"));
    }

    #[tokio::test]
    async fn a_log_started_at_an_offset_continues_from_it() {
        let log = MemoryLog::starting_at(1024, LogOffset(42));
        assert_eq!(log.latest().unwrap(), LogOffset(41));
        let appended = log.enqueue(Bytes::from_static(b"a"), Timestamp(1)).await.unwrap().durable().await.unwrap();
        assert_eq!(appended.offset, LogOffset(42));
        let mut tail = log.tail(LogOffset(41)).await.unwrap();
        assert_eq!(tail.poll(Duration::from_millis(10)).await.unwrap()[0].metadata.offset, LogOffset(42));
    }
}


#[cfg(test)]
mod retained_capacity_tests {
    use super::*;

    #[tokio::test]
    async fn unsupported_committed_trim_preserves_the_provider_prefix() {
        use crate::{
            log::CommittedLogTrim,
            reclaim::{
                kernel::{EdgeSet, Edges, Position, SourcePosition, SourceWatermarks, Src},
                ledger::{Ledger, ReclamationLedger},
            },
            sealing::cipher::Cipher,
        };
        use rtdb_types::{StorageEpoch, kernel::Incarnation};
        use std::{collections::BTreeMap, ops::RangeInclusive};

        struct ResolvedSource(BTreeMap<Src, SourcePosition>);

        impl SourceWatermarks for ResolvedSource {
            fn intake_at(&self, source: &Src, _: Position) -> Option<SourcePosition> {
                self.0.get(source).copied()
            }
        }

        impl Edges for ResolvedSource {
            fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(vec![]) }
            fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(vec![]) }
            fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet { EdgeSet::Known(vec![]) }
            fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> { Some(&self.0) }
        }

        let ledger = ReclamationLedger::new(Ledger::memory(), Incarnation([4; 32]), Arc::new(Cipher::new(&[2; 32]).unwrap()));
        let writer = ledger.initialize(1, Bytes::new()).await.unwrap();
        let coordinate = SourcePosition::from_parts(0, 0);
        let edges = ResolvedSource(BTreeMap::from([(Src::Source, coordinate)]));
        let floor = ledger.read().await.unwrap()
            .grant_source_trim(1, &edges, Src::Source, coordinate).await.unwrap().unwrap();
        let log = MemoryLog::new(1024);
        let payload = Bytes::from_static(b"source");
        log.enqueue(payload.clone(), Timestamp(1)).await.unwrap().durable().await.unwrap();

        let error = log.shared().unwrap().trim(&ledger, &writer, CommittedLogTrim::Source {
            original_journal: [7; 16], source_epoch: StorageEpoch(0), floor: &floor,
        }).await.unwrap_err();
        assert_eq!(error.code, "rtdb.storage/committed-trim-unsupported");
        assert_eq!(log.first_retained(), LogOffset(0));
        assert_eq!(log.read_range(LogOffset(0), LogOffset(1)).await.unwrap()[0].payload, payload);
    }

    #[tokio::test]
    async fn trimming_releases_the_prefix_and_repeats_as_a_no_op() {
        let log = MemoryLog::new(1024);
        for _ in 0..3 { log.enqueue(Bytes::from_static(b"r"), Timestamp(0)).await.unwrap().durable().await.unwrap(); }
        Log::trim_before(&log, LogOffset(2)).await.unwrap();
        assert_eq!(log.first_retained(), LogOffset(2));
        Log::trim_before(&log, LogOffset(1)).await.unwrap();
        assert_eq!(log.first_retained(), LogOffset(2));
    }

    #[tokio::test]
    async fn a_read_copy_holds_intake_credit_after_trim() {
        let log = MemoryLog::bounded_starting_at(1024, LogOffset(0), LOG_RECORD_OVERHEAD_BYTES + 1);
        log.enqueue(Bytes::from_static(b"a"), Timestamp(0)).await.unwrap().durable().await.unwrap();
        let records = log.read_range(LogOffset(0), LogOffset(1)).await.unwrap();
        log.truncate_before(LogOffset(1)).unwrap();
        assert!(matches!(
            log.enqueue(Bytes::from_static(b"b"), Timestamp(0)).await,
            Err(Error::AppendCapacity { .. }),
        ));
        assert_eq!(log.latest().unwrap(), LogOffset(0));
        drop(records);
        let receipt = log.enqueue(Bytes::from_static(b"b"), Timestamp(0)).await.unwrap();
        assert_eq!(receipt.durable().await.unwrap().offset, LogOffset(1));
    }
}

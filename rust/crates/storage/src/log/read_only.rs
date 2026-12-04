use super::log_file::{LogFile, RetainedBase};
use super::local::{
    LocalPositions, corrupt, inspect_record, inspect_record_body, is_record_separator, physical_maximum,
    read_record, read_record_header_at, read_stored_record_body,
};
use super::{
    AppendReceipt, Log, LogOffset, LogRecord, LogReplayTail, LogTail, ReplayHead, RetainedReplayStart, StoredLogRecord,
};
use crate::{
    Error, IoRegion, Result,
    object_store::ReadReservation,
    sealing::{ClassicKeyVault, ClassicObjectKeys},
};
use async_trait::async_trait;
use bytes::Bytes;
use rtdb_types::{Timestamp, kernel::Pos};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct ReadOnlyLocalLogOptions {
    pub maximum_message_bytes: usize,
    pub poll_interval: Duration,
    pub maximum_poll_records: usize,
    /// Payload bytes retained by one poll; record descriptors are bounded separately.
    pub maximum_poll_bytes: usize,
}

impl Default for ReadOnlyLocalLogOptions {
    fn default() -> Self {
        Self { maximum_message_bytes: 64 * 1024 * 1024, poll_interval: Duration::from_millis(10), maximum_poll_records: 1024, maximum_poll_bytes: 128 * 1024 * 1024 }
    }
}

pub struct ReadOnlyLocalLog {
    path: Arc<PathBuf>,
    lineage: Option<Uuid>,
    options: ReadOnlyLocalLogOptions,
    reads: Arc<IoRegion>,
    admit_replay_at_recovery: bool,
    keys: Option<Arc<ClassicObjectKeys>>,
    positions: LocalPositions,
}

impl ReadOnlyLocalLog {
    /// Opens the caller-selected LOG or REPLICA_LOG path without creating it or taking a writer lock.
    /// The external writer must preserve the append-only record sequence and offsets.
    pub fn open(path: impl AsRef<Path>, options: ReadOnlyLocalLogOptions) -> Result<Arc<Self>> {
        Self::open_with_reads(path.as_ref(), options, None, None)
    }

    /// Opens the external append-only log as in [`Self::open`] using the caller's I/O region.
    /// Opening and tip lookup use synchronous I/O. Replay readiness and delivery run in the caller's region.
    /// A closed region rejects opening and new replay reads.
    /// The caller stops its consumers and closes and drains the region before shutting down the runtime.
    pub fn open_in(path: impl AsRef<Path>, options: ReadOnlyLocalLogOptions, reads: Arc<IoRegion>) -> Result<Arc<Self>> {
        Self::open_with_reads(path.as_ref(), options, Some(reads), None)
    }

    pub fn open_with_key_slots(path: impl AsRef<Path>, options: ReadOnlyLocalLogOptions,
        reads: Arc<IoRegion>, keys: Arc<ClassicObjectKeys>,
    ) -> Result<Arc<Self>> {
        Self::open_with_reads(path.as_ref(), options, Some(reads), Some(keys))
    }

    fn open_with_reads(path: &Path, mut options: ReadOnlyLocalLogOptions, reads: Option<Arc<IoRegion>>,
        keys: Option<Arc<ClassicObjectKeys>>,
    ) -> Result<Arc<Self>> {
        let admit_replay_at_recovery = reads.is_some();
        let reads = reads.unwrap_or_else(IoRegion::new);
        let path = Arc::new(path.to_path_buf());
        let _discovery = reads.admit_read(path.clone(), ())?;
        if keys.is_none() {
            ClassicKeyVault::require_unsealed_log(&path).map_err(|error| Error::Task(error.to_string()))?;
        }
        let expanded = physical_maximum(options.maximum_message_bytes, keys.is_some())?;
        if keys.is_some() {
            options.maximum_poll_bytes = options.maximum_poll_bytes.max(expanded);
        }
        options.maximum_message_bytes = expanded;
        if options.maximum_message_bytes > i32::MAX as usize || options.poll_interval.is_zero() || options.maximum_poll_records == 0 || options.maximum_poll_bytes < options.maximum_message_bytes {
            return Err(Error::Task("read-only log requires a positive polling interval and record limit, an i32 message limit, and room for a maximum-size message".into()));
        }
        let lineage = match LogFile::open(&path, None)? {
            Some(mut file) => {
                latest_in_file(&mut file, &path, options.maximum_message_bytes)?;
                file.lineage()
            }
            None => None,
        };
        Ok(Arc::new(Self { path, lineage, options, reads, admit_replay_at_recovery, keys, positions: LocalPositions::default() }))
    }
}

fn latest_in_file(file: &mut LogFile, path: &Path, maximum: usize) -> Result<(LogOffset, u64)> {
    let length = file.records_len().map_err(|error| Error::io(path, error))?;
    Ok((latest_at_length(file, path, maximum, length, TipInspection::CurrentFile)?, length))
}

enum TipInspection { CurrentFile, CapturedPrefix }

fn latest_at_length(file: &mut LogFile, path: &Path, maximum: usize, length: u64, inspection: TipInspection) -> Result<LogOffset> {
    let first = file.first_offset();
    if length == first { return Ok(file.replay_start().after); }
    if length < first + 21 || length >= 1 << 48 { return Err(corrupt(path, length, "local log length is outside its framing bounds")); }
    file.seek(SeekFrom::Start(length - 8)).map_err(|error| Error::io(path, error))?;
    let mut trailer = [0; 8];
    file.read_exact(&mut trailer).map_err(|error| corrupt(path, length - 8, format!("incomplete final offset: {error}")))?;
    let offset = i64::from_be_bytes(trailer);
    if offset < first as i64 || offset as u64 >= length { return Err(corrupt(path, length - 8, "final offset is outside the log")); }
    let metadata = match inspection {
        TipInspection::CurrentFile => {
            file.seek(SeekFrom::Start(offset as u64)).map_err(|error| Error::io(path, error))?;
            inspect_record(file, path, maximum)?
        }
        TipInspection::CapturedPrefix => {
            let header = read_record_header_at(file, path, maximum, offset as u64, length)?;
            inspect_record_body(file, path, header)?
        }
    };
    if file.stream_position().map_err(|error| Error::io(path, error))? != length { return Err(corrupt(path, offset as u64, "final record does not end at the observed file length")); }
    Ok(metadata.offset)
}

fn unavailable(position: LogOffset) -> Error { unavailable_from(position, LogOffset(0)) }

fn unavailable_from(position: LogOffset, first: LogOffset) -> Error {
    Error::UnavailableLogRange { requested: position.0, first_retained: first.0 }
}

fn read_batch(file: &mut LogFile, path: &Path, options: &ReadOnlyLocalLogOptions, from: u64, to: u64, latest: LogOffset, keys: Option<&ClassicObjectKeys>) -> Result<(Vec<LogRecord>, u64)> {
    file.seek(SeekFrom::Start(from)).map_err(|error| Error::io(path, error))?;
    let mut records = Vec::new();
    let mut bytes = 0usize;
    let mut next = from;
    while next < to && latest.0 >= 0 && next <= latest.0 as u64 {
        if records.len() == options.maximum_poll_records || bytes.checked_add(options.maximum_message_bytes).is_none_or(|size| size > options.maximum_poll_bytes) { break; }
        let record = read_record(file, path, options.maximum_message_bytes, keys)?;
        bytes += record.payload.len();
        records.push(record);
        next = file.stream_position().map_err(|error| Error::io(path, error))?;
    }
    Ok((records, next))
}

impl ReadOnlyLocalLog {
    fn view(&self) -> Result<(LogOffset, Option<RetainedBase>)> {
        let _discovery = self.reads.admit_read(self.path.clone(), ())?;
        let Some(mut file) = LogFile::open(&self.path, self.lineage)? else { return Ok((LogOffset(-1), None)); };
        let (latest, _) = latest_in_file(&mut file, &self.path, self.options.maximum_message_bytes)?;
        Ok((latest, file.retained_base()))
    }

    fn open_tail(&self, after: LogOffset) -> Result<ReadOnlyTail> {
        if after.0 < -1 { return Err(unavailable(after)); }
        let _discovery = self.reads.admit_read(self.path.clone(), after)?;
        let (next, observed_length) = match LogFile::open(&self.path, self.lineage)? {
            None if after.0 == -1 => (0, 0),
            None => return Err(unavailable(after)),
            Some(mut file) => {
                let (latest, end) = latest_in_file(&mut file, &self.path, self.options.maximum_message_bytes)?;
                let start = file.replay_start();
                if after < start.after || after > latest { return Err(unavailable_from(after, start.first)); }
                let next = if after == start.after { start.first.0 as u64 } else {
                    file.seek(SeekFrom::Start(after.0 as u64)).map_err(|error| Error::io(self.path.as_ref(), error))?;
                    inspect_record(&mut file, &self.path, self.options.maximum_message_bytes)?;
                    file.stream_position().map_err(|error| Error::io(self.path.as_ref(), error))?
                };
                (next, end)
            }
        };
        if let Some(keys) = &self.keys { keys.require_local_offset(next as i64)?; }
        Ok(ReadOnlyTail {
            path: Arc::clone(&self.path),
            options: self.options.clone(),
            cursor: ReadOnlyCursor { after, next, observed_length, lineage: self.lineage },
            reads: self.reads.clone(),
            keys: self.keys.clone(),
        })
    }
}

#[async_trait]
impl super::SharedLog for ReadOnlyLocalLog {
    async fn append(&self, _: Bytes, _: Timestamp) -> Result<AppendReceipt> {
        Err(Error::ReadOnlyLog(self.path.as_ref().clone()))
    }

    fn latest(&self) -> Result<LogOffset> {
        self.view().map(|(latest, _)| latest)
    }

    async fn read_after(&self, after: LogOffset) -> Result<Box<dyn LogReplayTail>> {
        Ok(Box::new(self.open_tail(after)?))
    }
}

#[async_trait]
impl Log for ReadOnlyLocalLog {
    fn shared(&self) -> Option<&dyn super::SharedLog> { self.admit_replay_at_recovery.then_some(self as &dyn super::SharedLog) }
    fn log_lineage(&self) -> Option<Uuid> { self.lineage }
    async fn range(&self, from: LogOffset, to: LogOffset) -> Result<Box<dyn super::LogRange>> {
        file_range(self.reads.clone(), self.path.clone(), self.options.maximum_message_bytes, from, to, None, self.keys.clone(), self.lineage)
    }
    async fn enqueue(&self, payload: Bytes, time: Timestamp) -> Result<AppendReceipt> { super::SharedLog::append(self, payload, time).await }
    fn latest(&self) -> Result<LogOffset> { super::SharedLog::latest(self) }
    fn position_at_offset(&self, offset: LogOffset) -> Result<Pos> {
        if offset == LogOffset(-1) { return Ok(Pos(0)); }
        let _read = self.reads.admit_read(self.path.clone(), offset)?;
        let (latest, retained) = self.view()?;
        let first = retained.map_or(LogOffset(0), |base| base.replay_start().first);
        self.positions.find(&self.path, self.lineage, self.options.maximum_message_bytes, latest, None, retained, |_, raw| raw.cmp(&offset))?
            .map(|(position, _)| position)
            .ok_or_else(|| unavailable_from(offset, first))
    }
    fn offset_at_position(&self, position: Pos) -> Result<LogOffset> {
        if position == Pos(0) { return Ok(LogOffset(-1)); }
        let _read = self.reads.admit_read(self.path.clone(), position)?;
        let (latest, retained) = self.view()?;
        self.positions.find(&self.path, self.lineage, self.options.maximum_message_bytes, latest, None, retained, |at, _| at.cmp(&position))?
            .map(|(_, offset)| offset)
            .ok_or_else(|| Error::Task("No local log frame occupies the requested position".into()))
    }
    async fn retained_replay_start(&self) -> Result<Option<RetainedReplayStart>> {
        let _discovery = self.reads.admit_read(self.path.clone(), ())?;
        Ok(LogFile::open(&self.path, self.lineage)?.and_then(|file| file.retained_base()).map(RetainedBase::replay_start))
    }

    async fn tail(&self, after: LogOffset) -> Result<Box<dyn LogTail>> {
        Ok(Box::new(self.open_tail(after)?))
    }

    async fn read_range(&self, from: LogOffset, to: LogOffset) -> Result<Vec<LogRecord>> {
        if from.0 < 0 { return Err(unavailable(from)); }
        if to < from { return Err(Error::Task("log range end precedes its start".into())); }
        let _read = self.reads.admit_read(self.path.clone(), (from, to))?;
        let Some(mut file) = LogFile::open(&self.path, self.lineage)? else {
            return if from.0 == 0 { Ok(Vec::new()) } else { Err(unavailable(from)) };
        };
        let (latest, end) = latest_in_file(&mut file, &self.path, self.options.maximum_message_bytes)?;
        let first = file.replay_start().first;
        if from < first || from.0 as u64 > end { return Err(unavailable_from(from, first)); }
        if from.0 as u64 == end { return Ok(Vec::new()); }
        if from == to {
            file.seek(SeekFrom::Start(from.0 as u64)).map_err(|error| Error::io(self.path.as_ref(), error))?;
            read_record(&mut file, &self.path, self.options.maximum_message_bytes, self.keys.as_deref())?;
            return Ok(Vec::new());
        }
        let (records, next) = read_batch(&mut file, &self.path, &self.options, from.0 as u64, to.0 as u64, latest, self.keys.as_deref())?;
        if next < (to.0 as u64).min(end) { return Err(Error::LogReadLimit { maximum_records: self.options.maximum_poll_records, maximum_payload_bytes: self.options.maximum_poll_bytes }); }
        Ok(records)
    }
}

fn frame_end(file: &mut LogFile, path: &Path, start: u64, maximum: usize) -> Result<u64> {
    file.seek(SeekFrom::Start(start)).map_err(|error| Error::io(path, error))?;
    let mut header = [0; 13];
    file.read_exact(&mut header).map_err(|error| corrupt(path, start, error.to_string()))?;
    let size = i32::from_be_bytes(header[1..5].try_into().expect("fixed header"));
    if !is_record_separator(header[0]) || size < 0 || size as usize > maximum { return Err(corrupt(path, start, "invalid record header")); }
    let end = start.checked_add(21 + size as u64).ok_or_else(|| corrupt(path, start, "record end overflow"))?;
    file.seek(SeekFrom::Start(end - 8)).map_err(|error| Error::io(path, error))?;
    let mut trailer = [0; 8];
    file.read_exact(&mut trailer).map_err(|error| corrupt(path, start, error.to_string()))?;
    if i64::from_be_bytes(trailer) != start as i64 { return Err(corrupt(path, start, "record trailer does not name its start")); }
    Ok(end)
}

pub(super) fn file_range(reads: Arc<IoRegion>, path: Arc<PathBuf>, maximum: usize, from: LogOffset, to: LogOffset, durable: Option<LogOffset>, keys: Option<Arc<ClassicObjectKeys>>, lineage: Option<Uuid>)
    -> Result<Box<dyn super::LogRange>> {
    if from.0 < 0 { return Err(unavailable(from)); }
    if to < from { return Err(Error::Task("log range end precedes its start".into())); }
    let _discovery = reads.admit_read(path.clone(), (from, to, durable))?;
    let mut file = LogFile::open(&path, lineage)?;
    let end = if let Some(file) = &mut file {
        let length = file.records_len().map_err(|error| Error::io(path.as_ref(), error))?;
        let start = file.replay_start();
        if from < start.first { return Err(unavailable_from(from, start.first)); }
        let latest = match durable {
            Some(latest) => latest,
            None if length == file.first_offset() => start.after,
            None => {
                if length < file.first_offset() + 21 || length >= 1 << 48 { return Err(corrupt(&path, length, "invalid log length")); }
                file.seek(SeekFrom::Start(length - 8)).map_err(|error| Error::io(path.as_ref(), error))?;
                let mut trailer = [0; 8];
                file.read_exact(&mut trailer).map_err(|error| corrupt(&path, length - 8, error.to_string()))?;
                LogOffset(i64::from_be_bytes(trailer))
            }
        };
        let end = if latest == start.after { file.first_offset() } else {
            if latest < start.first || latest.0 as u64 >= length { return Err(corrupt(&path, length, "invalid final offset")); }
            frame_end(file, &path, latest.0 as u64, maximum)?
        };
        if durable.is_none() && end != length { return Err(corrupt(&path, end, "final record does not end at file length")); }
        if (from.0 as u64) < end { frame_end(file, &path, from.0 as u64, maximum)?; }
        end.min(to.0 as u64)
    } else if durable.is_some_and(|latest| latest.0 >= 0) {
        return Err(corrupt(&path, 0, "durable log file disappeared"));
    } else {
        0
    };
    Ok(Box::new(FileRange { file, path, reads, maximum, next: from.0 as u64, end, keys }))
}

struct FileRange { file: Option<LogFile>, path: Arc<PathBuf>, reads: Arc<IoRegion>, maximum: usize, next: u64, end: u64, keys: Option<Arc<ClassicObjectKeys>> }
#[async_trait]
impl super::LogRange for FileRange {
    fn allocation_bound(&self) -> usize { self.maximum.saturating_mul(if self.keys.is_some() { 2 } else { 1 }).saturating_add(256) }
    async fn next(&mut self, reservation: crate::object_store::ReadReservation) -> Result<Option<LogRecord>> {
        if reservation.length() < self.allocation_bound() { return Err(Error::Task("log read reservation is too small".into())); }
        if self.next >= self.end { return Ok(None); }
        let _read = self.reads.admit_read(self.path.clone(), (self.next, self.end))?;
        let file = self.file.as_mut().ok_or_else(|| unavailable(LogOffset(self.next as i64)))?;
        file.seek(SeekFrom::Start(self.next)).map_err(|error| Error::io(self.path.as_ref(), error))?;
        let record = read_record(file, &self.path, self.maximum, self.keys.as_deref())?;
        self.next = file.stream_position().map_err(|error| Error::io(self.path.as_ref(), error))?;
        record.retain(reservation).map(Some)
    }
}

#[derive(Clone, Copy)]
struct ReadOnlyCursor { after: LogOffset, next: u64, observed_length: u64, lineage: Option<Uuid> }

impl ReadOnlyCursor {
    fn observe(self, path: &Path, maximum: usize) -> Result<Option<(LogFile, LogOffset, u64)>> {
        let Some(mut file) = LogFile::open(path, self.lineage)? else {
            return if self.observed_length == 0 { Ok(None) } else { Err(corrupt(path, self.next, "observed log disappeared")) };
        };
        let first = file.replay_start().first;
        if self.next < first.0 as u64 {
            return Err(unavailable_from(LogOffset(self.next as i64), first));
        }
        let (latest, end) = latest_in_file(&mut file, path, maximum)?;
        if end < self.observed_length || end < self.next || latest < self.after {
            return Err(corrupt(path, end, "observed log was truncated"));
        }
        Ok(Some((file, latest, end)))
    }

    fn prepare_head(self, path: &Path, maximum: usize) -> Result<(Option<ReplayHead>, u64)> {
        let Some((mut file, latest, end)) = self.observe(path, maximum)? else {
            return Ok((None, 0));
        };
        if latest == self.after {
            return Ok((None, end));
        }
        if self.next > latest.0 as u64 { return Err(corrupt(path, self.next, "complete tip yielded no record")); }
        let header = read_record_header_at(&mut file, path, maximum, self.next, end)?;
        Ok((Some(header.replay_head()), end))
    }

    fn materialize_head<R>(
        self,
        path: &Path,
        maximum: usize,
        head: ReplayHead,
        reservation: ReadReservation,
        keys: Option<&ClassicObjectKeys>,
        inspect: fn(&[u8]) -> R,
    ) -> Result<(LogRecord, R, u64)> {
        if head.metadata.offset.0 != self.next as i64 {
            return Err(Error::Task("log replay head does not match the next position".into()));
        }
        let mut file = LogFile::open(path, self.lineage)?
            .ok_or_else(|| corrupt(path, self.next, "observed log disappeared"))?;
        let first = file.replay_start().first;
        if head.metadata.offset < first {
            return Err(unavailable_from(head.metadata.offset, first));
        }
        let length = file.records_len().map_err(|error| Error::io(path, error))?;
        if length < self.observed_length { return Err(corrupt(path, length, "observed log was truncated")); }
        let latest = latest_at_length(&mut file, path, maximum, self.observed_length, TipInspection::CapturedPrefix)?;
        if head.metadata.offset > latest { return Err(Error::Task("log replay head exceeds the observed tip".into())); }
        let header = read_record_header_at(&mut file, path, maximum, self.next, self.observed_length)?;
        if header.replay_head() != head {
            return Err(corrupt(path, self.next, "log replay head changed before delivery"));
        }
        if reservation.length() < head.allocation_bound {
            return Err(Error::Task("log read reservation is too small".into()));
        }
        let (record, evidence) = read_stored_record_body(&mut file, path, header, keys, inspect)?;
        let next = file.stream_position().map_err(|error| Error::io(path, error))?;
        Ok((record.retain(reservation)?, evidence, next))
    }
}

struct ReadOnlyTail {
    path: Arc<PathBuf>,
    options: ReadOnlyLocalLogOptions,
    cursor: ReadOnlyCursor,
    reads: Arc<IoRegion>,
    keys: Option<Arc<ClassicObjectKeys>>,
}

impl ReadOnlyTail {
    fn read_available(&mut self) -> Result<Vec<LogRecord>> {
        let _read = self.reads.admit_read(self.path.clone(), self.cursor.next)?;
        let Some((mut file, latest, end)) = self.cursor.observe(&self.path, self.options.maximum_message_bytes)? else { return Ok(Vec::new()); };
        self.cursor.observed_length = end;
        if latest == self.cursor.after { return Ok(Vec::new()); }
        let (records, next) = read_batch(&mut file, &self.path, &self.options, self.cursor.next, end, latest, self.keys.as_deref())?;
        let last = records.last().ok_or_else(|| corrupt(&self.path, self.cursor.next, "complete tip yielded no record"))?;
        self.cursor.after = last.metadata.offset;
        self.cursor.next = next;
        Ok(records)
    }

    async fn wait_to_poll(&self, deadline: tokio::time::Instant) -> bool {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() { return false; }
        tokio::time::sleep(remaining.min(self.options.poll_interval)).await;
        true
    }
}

fn poll_deadline(timeout: Duration) -> Result<tokio::time::Instant> {
    tokio::time::Instant::now().checked_add(timeout).ok_or_else(|| Error::Task("local log poll deadline overflow".into()))
}

#[async_trait]
impl LogTail for ReadOnlyTail {
    async fn poll(&mut self, timeout: Duration) -> Result<Vec<LogRecord>> {
        let deadline = poll_deadline(timeout)?;
        loop {
            let records = self.read_available()?;
            if !records.is_empty() { return Ok(records); }
            if !self.wait_to_poll(deadline).await { return Ok(Vec::new()); }
        }
    }
}

#[async_trait]
impl LogReplayTail for ReadOnlyTail {
    async fn poll_head(&mut self, timeout: Duration) -> Result<Option<ReplayHead>> {
        let deadline = poll_deadline(timeout)?;
        loop {
            let maximum = self.options.maximum_message_bytes;
            let (head, observed_length) = self
                .reads
                .read(self.path.clone(), self.cursor, move |path, cursor| {
                    cursor.prepare_head(path, maximum)
                })
                .await?;
            self.cursor.observed_length = observed_length;
            if head.is_some() {
                return Ok(head);
            }
            if !self.wait_to_poll(deadline).await {
                return Ok(None);
            }
        }
    }

    async fn read_head(
        &mut self,
        head: ReplayHead,
        reservation: ReadReservation,
    ) -> Result<LogRecord> {
        self.deliver_head(head, reservation, |_| ())
            .await
            .map(|(record, ())| record)
    }

    async fn read_stored_head(
        &mut self,
        head: ReplayHead,
        reservation: ReadReservation,
    ) -> Result<StoredLogRecord> {
        let (record, digest) = self
            .deliver_head(head, reservation, super::stored_frame_digest)
            .await?;
        Ok(StoredLogRecord {
            record,
            digest,
            authenticated: None,
        })
    }
}

impl ReadOnlyTail {
    async fn deliver_head<R: Send + 'static>(
        &mut self,
        head: ReplayHead,
        reservation: ReadReservation,
        inspect: fn(&[u8]) -> R,
    ) -> Result<(LogRecord, R)> {
        let maximum = self.options.maximum_message_bytes;
        let keys = self.keys.clone();
        let (record, evidence, next) = self
            .reads
            .read(self.path.clone(), self.cursor, move |path, cursor| {
                cursor.materialize_head(path, maximum, head, reservation, keys.as_deref(), inspect)
        })
            .await?;
        self.cursor.after = record.metadata.offset;
        self.cursor.next = next;
        Ok((record, evidence))
    }
}

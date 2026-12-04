use std::sync::{Arc, OnceLock, Weak};

use bytes::Bytes;
use logkeeper::{Condition, Log, RegisterError, RegisterStore, Tag, head_key};
use logkeeper_contract::{BoxFuture, DbRef, Digest32, Head, HeadRecord, HeadVersion, Lsn, ReadResult, Refusal, SegmentId, SegmentRef, Versioned};

const TAG: &[u8] = b"rtdb/head-scope/v2\0";

tokio::task_local! {
    pub(crate) static ROLLING_FROM: SegmentId;
    pub(crate) static PARK_CUT: (DbRef, HeadVersion, Lsn, RecordedCut);
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecordedCut {
    pub time_micros: Option<i64>,
    pub frame_digest: Option<Digest32>,
    pub(crate) pending: Option<(Lsn, i64)>,
}

impl RecordedCut {
    pub fn parked(time_micros: Option<i64>, frame_digest: Digest32) -> Self {
        Self { time_micros, frame_digest: Some(frame_digest), pending: None }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct HeadObservation {
    pub head: Versioned<Head>,
    pub writer_epoch: u64,
    pub cut: RecordedCut,
}

pub enum FrameTime {
    Control,
    Batch(i64),
    Pending(i64),
    Terminal(Lsn),
}

#[derive(Clone, Copy)]
pub struct CutCodec {
    pub frame: fn(&[u8]) -> rtdb_types::Result<(Digest32, FrameTime)>,
    pub root_time: fn(&[u8]) -> Option<i64>,
}

pub struct ScopedHeadRegisters {
    store: Arc<dyn RegisterStore>,
    source: OnceLock<(Weak<Log>, CutCodec)>,
}

impl ScopedHeadRegisters {
    pub fn new(store: Arc<dyn RegisterStore>) -> Self { Self { store, source: OnceLock::new() } }

    pub fn bind_log(&self, log: &Arc<Log>, codec: CutCodec) {
        let _ = self.source.set((Arc::downgrade(log), codec));
    }

    pub(crate) fn for_pool(&self) -> Self { Self::new(Arc::clone(&self.store)) }

    pub async fn read(&self, db: &DbRef) -> ReadResult<HeadObservation> {
        let key = head_key(db);
        let (bytes, _) = self.store.get(&key).await.map_err(|error| match error {
            RegisterError::Busy => Refusal::Busy,
            _ => Refusal::Unreachable,
        })?.ok_or(Refusal::NotFound)?;
        let (record, writer_epoch, cut, _) = decode(&bytes).ok_or(Refusal::Corrupted)?;
        if record.db != *db { return Err(Refusal::Corrupted); }
        Ok(HeadObservation { head: Versioned { version: record.version, value: record.head }, writer_epoch, cut })
    }
}

fn take_option<T, const N: usize>(bytes: &mut &[u8], parse: impl FnOnce([u8; N]) -> T) -> Option<Option<T>> {
    let (tag, rest) = bytes.split_first()?;
    *bytes = rest;
    match tag {
        0 => Some(None),
        1 => {
            let (field, rest) = bytes.split_first_chunk::<N>()?;
            *bytes = rest;
            Some(Some(parse(*field)))
        }
        _ => None,
    }
}

/// The Logkeeper head, writer installation epoch and cut evidence share a conditional put.
fn decode(bytes: &[u8]) -> Option<(HeadRecord, u64, RecordedCut, &[u8])> {
    let (encoded_epoch, mut record) = bytes.strip_prefix(TAG)?.split_first_chunk::<8>()?;
    let epoch = u64::from_be_bytes(*encoded_epoch);
    let time_micros = take_option(&mut record, i64::from_be_bytes)?;
    let frame_digest = take_option(&mut record, |field: [u8; 32]| field)?;
    let pending = take_option(&mut record, |field: [u8; 16]| {
        let (position, time) = field.split_at(8);
        (Lsn(u64::from_be_bytes(position.try_into().unwrap())), i64::from_be_bytes(time.try_into().unwrap()))
    })?;
    let head = HeadRecord::decode(record)?;
    let valid = epoch > 0 && epoch <= head.version.0
        && (matches!(head.head, Head::Hot { .. }) || epoch == head.version.0)
        && pending.is_none_or(|(position, _)| position <= head.head.recorded())
        && (head.head.recorded() != Lsn(0) || frame_digest.is_none() && time_micros.is_none() && pending.is_none());
    valid.then_some((head, epoch, RecordedCut { time_micros, frame_digest, pending }, record))
}

pub fn decode_head_record(bytes: &[u8]) -> Option<HeadRecord> {
    decode(bytes).map(|(record, _, _, _)| record)
}

fn put_option(out: &mut Vec<u8>, present: bool) {
    out.push(u8::from(present));
}

fn encode(epoch: u64, cut: RecordedCut, record: &[u8]) -> Bytes {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(TAG);
    bytes.extend_from_slice(&epoch.to_be_bytes());
    put_option(&mut bytes, cut.time_micros.is_some());
    if let Some(time) = cut.time_micros { bytes.extend_from_slice(&time.to_be_bytes()); }
    put_option(&mut bytes, cut.frame_digest.is_some());
    if let Some(digest) = cut.frame_digest { bytes.extend_from_slice(&digest); }
    put_option(&mut bytes, cut.pending.is_some());
    if let Some((position, time)) = cut.pending {
        bytes.extend_from_slice(&position.0.to_be_bytes());
        bytes.extend_from_slice(&time.to_be_bytes());
    }
    bytes.extend_from_slice(record);
    bytes.into()
}

impl ScopedHeadRegisters {
    async fn cut(&self, next: &HeadRecord, before: Option<&(HeadRecord, u64, RecordedCut)>) -> Result<RecordedCut, RegisterError> {
        let at = next.head.recorded();
        if matches!(next.head, Head::End { .. }) || at == Lsn(0) { return Ok(RecordedCut::default()); }
        if let Some((current, _, cut)) = before {
            if let Ok(park) = PARK_CUT.try_with(|(db, version, position, cut)| {
                (*db == next.db && *version == current.version && *position == at).then_some(*cut)
            }) && let Some(park) = park { return Ok(park); }
            if current.head.recorded() == at { return Ok(*cut); }
        }
        let Some((log, codec)) = self.source.get() else { return Ok(RecordedCut::default()); };
        match (&next.head, before) {
            (Head::Hot { genesis, .. }, Some((current, _, cut))) => {
                let log = log.upgrade().ok_or_else(malformed)?;
                // The successor genesis certifies the predecessor's fenced end before the CAS publishes it.
                let segment = log.predecessor(&SegmentRef::new(genesis.clone())).await.map_err(unreadable)?;
                let segment = segment.ok_or_else(malformed)?;
                if current.head.segment().is_none_or(|old| old.id != segment.id) { return Err(malformed()); }
                recovered_cut(&log, codec, &segment, at, *cut).await
            }
            (Head::Cold { root, .. }, _) => Ok(RecordedCut { time_micros: (codec.root_time)(root), ..RecordedCut::default() }),
            _ => Ok(RecordedCut::default()),
        }
    }
}

fn unreadable(error: Refusal) -> RegisterError {
    RegisterError::Failed(format!("Cannot record the fenced head cut: {error:?}"))
}

async fn recovered_cut(log: &Log, codec: &CutCodec, segment: &SegmentRef, at: Lsn, previous: RecordedCut) -> Result<RecordedCut, RegisterError> {
    const PAGE: u64 = 32;
    let frame = |bytes: &[u8]| (codec.frame)(bytes).map_err(|error| RegisterError::Failed(error.to_string()));
    let mut cut = RecordedCut { time_micros: previous.time_micros, ..RecordedCut::default() };
    let mut through = at;
    while through >= segment.genesis.base {
        let from = segment.genesis.base.0.max(through.0.saturating_sub(PAGE - 1));
        let page = log.read(segment, Lsn(from), (through.0 - from + 1) as usize).await.map_err(unreadable)?;
        let mut records: Vec<_> = page.records.into_iter().take_while(|(lsn, _)| *lsn <= through).collect();
        if records.last().is_none_or(|(lsn, _)| *lsn != through) || records.len() as u64 != through.0 - from + 1 {
            // Some batches exceed a read's byte limit. Read the required suffix directly in that case.
            records = log.read(segment, through, 1).await.map_err(unreadable)?.records;
            if records.first().is_none_or(|(lsn, _)| *lsn != through) { return Err(malformed()); }
            records.truncate(1);
        }
        let first = records.first().ok_or_else(malformed)?.0;
        for (lsn, record) in records.into_iter().rev() {
            let (digest, time) = frame(&record.bytes)?;
            if lsn == at { cut.frame_digest = Some(digest); }
            match time {
                FrameTime::Control => {}
                FrameTime::Batch(time) => {
                    cut.time_micros = Some(time);
                    return Ok(cut);
                }
                FrameTime::Pending(time) => {
                    cut.pending = Some((lsn, time));
                }
                FrameTime::Terminal(original) => {
                    let time = if original >= segment.genesis.base {
                        let page = log.read(segment, original, 1).await.map_err(unreadable)?;
                        let (_, record) = page.records.first().filter(|(lsn, _)| *lsn == original).ok_or_else(malformed)?;
                        let (_, FrameTime::Pending(time)) = frame(&record.bytes)? else { return Err(malformed()); };
                        time
                    } else {
                        previous.pending.filter(|(lsn, _)| *lsn == original).ok_or_else(malformed)?.1
                    };
                    cut.time_micros = Some(time);
                    return Ok(cut);
                }
            }
        }
        through = Lsn(first.0 - 1);
    }
    cut.pending = cut.pending.or(previous.pending);
    Ok(cut)
}

fn malformed() -> RegisterError { RegisterError::Failed("Invalid RTDB head register".into()) }

impl RegisterStore for ScopedHeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            let Some((bytes, tag)) = self.store.get(key).await? else { return Ok(None) };
            let (_, _, _, raw) = decode(&bytes).ok_or_else(malformed)?;
            Ok(Some((Bytes::copy_from_slice(raw), tag)))
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            let next = HeadRecord::decode(&bytes).ok_or_else(malformed)?;
            if key != head_key(&next.db) { return Err(malformed()); }
            let roll = ROLLING_FROM.try_with(|segment| *segment).ok();
            let before = match &condition {
                Condition::Matches(expected) if roll.is_some() || next.head.recorded() != Lsn(0) && !matches!(next.head, Head::End { .. }) => {
                    let Some((before, tag)) = self.store.get(key).await? else { return Err(RegisterError::Lost); };
                    if &tag != expected { return Err(RegisterError::Lost); }
                    let (before, epoch, cut, _) = decode(&before).ok_or_else(malformed)?;
                    if before.db != next.db { return Err(malformed()); }
                    Some((before, epoch, cut))
                }
                _ => None,
            };
            let epoch = match (roll, before.as_ref(), &next.head) {
                (Some(segment), Some((before, epoch, _)), Head::Hot { writer, .. })
                    if matches!(before.head, Head::Hot { segment: from, writer: previous, .. } if from == segment && previous == *writer) => *epoch,
                (Some(_), _, _) => return Err(RegisterError::Lost),
                (None, _, _) => next.version.0,
            };
            let cut = self.cut(&next, before.as_ref()).await?;
            self.store.put(key, encode(epoch, cut, &bytes), condition).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper::MemoryRegisters;
    use logkeeper_contract::{CellId, DbId, EMPTY_CHAIN, PoolId, RootBasis};

    #[test]
    fn a_head_with_a_scope_but_without_the_recorded_cut_format_is_refused() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            db, version: HeadVersion(1), nonce: 0,
            head: Head::Cold { root: Bytes::new(), through: Lsn(0), chain: EMPTY_CHAIN, basis: RootBasis::Empty, last_masking: Lsn(0) },
        };
        let mut legacy = b"rtdb/head-scope/v1\0".to_vec();
        legacy.extend_from_slice(&1u64.to_be_bytes());
        legacy.extend_from_slice(&record.bytes());
        assert_eq!(decode_head_record(&legacy), None);
        assert_eq!(decode_head_record(&encode(1, RecordedCut::default(), &record.bytes())), Some(record));
    }

    #[tokio::test]
    async fn an_old_head_without_a_writer_installation_epoch_is_refused() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            db: db.clone(), version: HeadVersion(1), nonce: 0,
            head: Head::Cold { root: Bytes::new(), through: Lsn(0), chain: EMPTY_CHAIN, basis: RootBasis::Empty, last_masking: Lsn(0) },
        };
        let bytes = Bytes::from(record.bytes());
        store.put(&head_key(&db), bytes, Condition::Absent).await.unwrap();
        assert_eq!(registers.read(&db).await, Err(Refusal::Corrupted));
    }
}

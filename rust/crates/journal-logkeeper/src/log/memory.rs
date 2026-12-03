//! An in-process [`Log`] for RTDB tests: one register per database and one record list per segment, with a hook for a
//! record accepted by one keeper only, which a fence adopts into the recovered end (SPEC r4 §2.4, §9 Q3).

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use bytes::Bytes;

use super::{
    BoxFuture, DbId, Genesis, Head, HeadVersion, KeeperId, Log, LogError, LogResult, Lsn, Next, Page, Predecessor, Query,
    Record, SegmentId, Versioned, WriterKey, root_digest,
};

struct Segment {
    genesis: Genesis,
    writer: Option<WriterKey>,
    base: u64,
    /// Committed records, from `base`.
    records: Vec<Record>,
    /// Records above `records` accepted by one keeper only: `query` counts them in `target`, a fence adopts them.
    minority: Vec<Record>,
    fenced: bool,
    masking_base: u64,
    /// The first position a read still returns: a trim raises it.
    floor: u64,
}

impl Segment {
    fn end(&self) -> u64 { self.base + self.records.len() as u64 - 1 }

    fn last_masking(&self, records: &[Record]) -> u64 {
        records.iter().enumerate().rev().find(|(_, record)| record.masking)
            .map_or(self.masking_base, |(offset, _)| self.base + offset as u64)
    }

    fn fence(&mut self) -> u64 {
        self.fenced = true;
        self.records.append(&mut self.minority);
        self.end()
    }
}

#[derive(Default)]
struct State {
    heads: HashMap<DbId, Versioned>,
    segments: HashMap<SegmentId, Segment>,
    next_segment: u128,
    /// Writers the keepers have not heard from for `q`: any caller may fence their segments (SPEC r4 §2.6, S1).
    silent: std::collections::HashSet<WriterKey>,
}

impl State {
    /// S1: the writer may fence at any time; anyone else only after the writer's silence.
    fn may_fence(&self, segment: SegmentId, caller: WriterKey) -> LogResult<()> {
        let writer = self.segments.get(&segment).ok_or(LogError::Unknown)?.writer;
        match writer {
            Some(writer) if writer != caller && !self.silent.contains(&writer) => Err(LogError::Unauthorized),
            _ => Ok(()),
        }
    }
}

/// The shared log; [`MemoryLog::as_writer`] gives the handle one writer key calls through.
#[derive(Clone, Default)]
pub struct MemoryLog {
    state: Arc<Mutex<State>>,
}

/// A caller of the log: appends are admitted only from the key a segment's genesis names.
#[derive(Clone)]
pub struct MemoryLogHandle {
    log: MemoryLog,
    key: WriterKey,
}

impl MemoryLog {
    pub fn as_writer(&self, key: WriterKey) -> MemoryLogHandle {
        MemoryLogHandle { log: self.clone(), key }
    }

    /// A record one keeper accepted above the committed end of `segment`, as an append that timed out leaves.
    pub fn accept_on_minority(&self, segment: SegmentId, record: Record) {
        let mut state = self.state.lock().unwrap();
        if let Some(segment) = state.segments.get_mut(&segment) {
            segment.minority.push(record);
        }
    }

    /// The keepers have not heard from `writer` for `q`: from now on any caller may fence its segments.
    pub fn silence(&self, writer: WriterKey) {
        self.state.lock().unwrap().silent.insert(writer);
    }

    fn locked<T>(&self, f: impl FnOnce(&mut State) -> LogResult<T>) -> LogResult<T> {
        f(&mut self.state.lock().unwrap())
    }
}

fn ready<'a, T: Send + 'a>(value: T) -> BoxFuture<'a, T> { Box::pin(async move { value }) }

impl Log for MemoryLogHandle {
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.log.locked(|state| state.heads.get(&db).cloned().ok_or(LogError::Unknown)))
    }

    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.log.locked(|state| {
            if state.heads.contains_key(&db) {
                return Err(LogError::Exists);
            }
            let head = Versioned { version: HeadVersion(1), head: Head::Cold { root, through: Lsn(0) } };
            state.heads.insert(db, head.clone());
            Ok(head)
        }))
    }

    fn adopt(&self, db: DbId, root: Bytes, through: Lsn) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.log.locked(|state| {
            if state.heads.contains_key(&db) {
                return Err(LogError::Exists);
            }
            let head = Versioned { version: HeadVersion(1), head: Head::Cold { root, through } };
            state.heads.insert(db, head.clone());
            Ok(head)
        }))
    }

    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.log.locked(|state| {
            let current = state.heads.get(&db).cloned().ok_or(LogError::Unknown)?;
            if current.version != expected {
                return Err(LogError::Moved { current });
            }
            if let Head::Hot { segment, .. } = &current.head {
                state.may_fence(*segment, self.key)?;
            }
            let (end, masking, hot) = match &current.head {
                Head::Hot { segment, .. } => {
                    let segment = state.segments.get_mut(segment).ok_or(LogError::Unknown)?;
                    let end = segment.fence();
                    (end, segment.last_masking(&segment.records), true)
                }
                Head::Cold { through, .. } => (through.0, through.0, false),
                Head::End { .. } => return Err(LogError::Ended),
            };
            let head = match next {
                Next::Hot { writer } => {
                    state.next_segment += 1;
                    let segment = SegmentId(state.next_segment);
                    let predecessor = match &current.head {
                        Head::Hot { segment, .. } => Predecessor::Segment { id: *segment, end: Lsn(end) },
                        Head::Cold { root, through } => Predecessor::Root { digest: root_digest(root), through: *through },
                        Head::End { .. } => return Err(LogError::Ended),
                    };
                    let genesis = Genesis {
                        db, writer, base: Lsn(end + 1), predecessor,
                        members: (0..3).map(|member| KeeperId(segment.0 * 3 + member)).collect(), masking_base: Lsn(masking),
                    };
                    state.segments.insert(segment, Segment {
                        genesis: genesis.clone(), writer: Some(writer), base: end + 1, records: Vec::new(), minority: Vec::new(), fenced: false,
                        masking_base: masking, floor: end + 1,
                    });
                    Head::Hot { segment, writer, genesis }
                }
                // From `Hot`, exactly the recovered end; from `Cold`, strictly past it, by the records a catalog-only root folds.
                Next::Cold { root, through } => match (hot, through.0.cmp(&end)) {
                    (true, std::cmp::Ordering::Less) => return Err(LogError::TailBeyondRoot { end: Lsn(end) }),
                    (true, std::cmp::Ordering::Greater) | (false, std::cmp::Ordering::Less | std::cmp::Ordering::Equal) => {
                        return Err(LogError::RootBeyondTail { end: Lsn(end) });
                    }
                    _ => Head::Cold { root, through },
                },
                Next::End { root, successor, lost } => Head::End { end: Lsn(end), root, successor, lost },
            };
            let sealed = Versioned { version: HeadVersion(expected.0 + 1), head };
            state.heads.insert(db, sealed.clone());
            Ok(sealed)
        }))
    }

    fn append(&self, segment: SegmentId, at: Lsn, records: Vec<Record>) -> BoxFuture<'_, LogResult<Lsn>> {
        ready(self.log.locked(|state| {
            let segment = state.segments.get_mut(&segment).ok_or(LogError::Unknown)?;
            if segment.writer != Some(self.key) {
                return Err(LogError::Unauthorized);
            }
            if segment.fenced {
                return Err(LogError::Fenced);
            }
            if at.0 != segment.end() + 1 {
                return Err(LogError::Conflict { head: Lsn(segment.end()) });
            }
            segment.records.extend(records);
            Ok(Lsn(segment.end()))
        }))
    }

    fn query(&self, segment: SegmentId) -> BoxFuture<'_, LogResult<Query>> {
        ready(self.log.locked(|state| {
            let segment = state.segments.get(&segment).ok_or(LogError::Unknown)?;
            let accepted: Vec<Record> = segment.records.iter().chain(&segment.minority).cloned().collect();
            Ok(Query {
                fenced: segment.fenced,
                target: Lsn(segment.base + accepted.len() as u64 - 1),
                commit: Lsn(segment.end()),
                last_masking: Lsn(segment.last_masking(&accepted)),
            })
        }))
    }

    fn genesis(&self, segment: SegmentId) -> BoxFuture<'_, LogResult<Genesis>> {
        ready(self.log.locked(|state| state.segments.get(&segment).map(|segment| segment.genesis.clone()).ok_or(LogError::Unknown)))
    }

    fn read(&self, segment: SegmentId, from: Lsn, max: usize) -> BoxFuture<'_, LogResult<Page>> {
        ready(self.log.locked(|state| {
            let segment = state.segments.get(&segment).ok_or(LogError::Unknown)?;
            let skip = usize::try_from(from.0.max(segment.floor).saturating_sub(segment.base)).unwrap_or(usize::MAX);
            let records = segment.records.iter().enumerate().skip(skip).take(max)
                .map(|(offset, record)| (Lsn(segment.base + offset as u64), record.bytes.clone()))
                .collect();
            Ok(Page { floor: Lsn(segment.floor), head: Lsn(segment.end()), ended: segment.fenced, records })
        }))
    }

    fn trim(&self, segment: SegmentId, through: Lsn) -> BoxFuture<'_, LogResult<()>> {
        ready(self.log.locked(|state| {
            let segment = state.segments.get_mut(&segment).ok_or(LogError::Unknown)?;
            if segment.writer != Some(self.key) {
                return Err(LogError::Unauthorized);
            }
            segment.floor = segment.floor.max(through.0.saturating_add(1)).min(segment.end() + 1);
            Ok(())
        }))
    }

    fn fence(&self, segment: SegmentId) -> BoxFuture<'_, LogResult<Lsn>> {
        ready(self.log.locked(|state| {
            state.may_fence(segment, self.key)?;
            state.segments.get_mut(&segment).map(|segment| Lsn(segment.fence())).ok_or(LogError::Unknown)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db() -> DbId { DbId(uuid::Uuid::from_u128(7)) }

    async fn awake(log: &MemoryLog, key: WriterKey) -> (MemoryLogHandle, SegmentId, HeadVersion) {
        let handle = log.as_writer(key);
        let born = handle.create(db(), Bytes::from_static(b"empty")).await.unwrap();
        let won = handle.seal(db(), born.version, Next::Hot { writer: key }).await.unwrap();
        let Head::Hot { segment, .. } = won.head else { panic!("a wake installs a Hot head") };
        (handle, segment, won.version)
    }

    #[tokio::test]
    async fn a_known_stale_seal_keeps_the_current_segment_appendable() {
        let log = MemoryLog::default();
        let writer = log.as_writer(WriterKey([1; 32]));
        let born = writer.create(db(), Bytes::from_static(b"empty")).await.unwrap();
        let current = writer.seal(db(), born.version, Next::Hot { writer: WriterKey([1; 32]) }).await.unwrap();
        let Head::Hot { segment, .. } = &current.head else { panic!("a wake installs a Hot head") };

        let parked = Next::Cold { root: Bytes::from_static(b"stale"), through: Lsn(0) };
        assert_eq!(writer.seal(db(), born.version, parked).await, Err(LogError::Moved { current: current.clone() }));
        let record = Record::plain(Bytes::from_static(b"write"));
        assert_eq!(writer.append(*segment, Lsn(1), vec![record]).await, Ok(Lsn(1)));
    }

    #[tokio::test]
    async fn a_park_naming_less_than_the_adopted_tail_is_refused_with_the_recovered_end() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, WriterKey([1; 32])).await;
        writer.append(segment, Lsn(1), vec![Record::plain(Bytes::from_static(b"a"))]).await.unwrap();
        log.accept_on_minority(segment, Record::masking(Bytes::from_static(b"b")));
        let query = writer.query(segment).await.unwrap();
        assert_eq!((query.target, query.commit, query.last_masking), (Lsn(2), Lsn(1), Lsn(2)));
        assert!(!query.answers_at(Lsn(2)), "the target is not committed");
        let parked = writer.seal(db(), version, Next::Cold { root: Bytes::from_static(b"r"), through: Lsn(1) }).await;
        assert_eq!(parked, Err(LogError::TailBeyondRoot { end: Lsn(2) }));
        let parked = writer.seal(db(), version, Next::Cold { root: Bytes::from_static(b"r"), through: Lsn(2) }).await.unwrap();
        assert_eq!(parked.head, Head::Cold { root: Bytes::from_static(b"r"), through: Lsn(2) });
    }

    #[tokio::test]
    async fn a_park_from_hot_names_exactly_the_recovered_end_and_a_cold_reroot_passes_it() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, WriterKey([1; 32])).await;
        writer.append(segment, Lsn(1), vec![Record::plain(Bytes::from_static(b"a"))]).await.unwrap();
        let root = |through| Next::Cold { root: Bytes::from_static(b"r"), through: Lsn(through) };
        assert_eq!(writer.seal(db(), version, root(2)).await, Err(LogError::RootBeyondTail { end: Lsn(1) }));
        let parked = writer.seal(db(), version, root(1)).await.unwrap();

        assert_eq!(writer.seal(db(), parked.version, root(0)).await, Err(LogError::RootBeyondTail { end: Lsn(1) }));
        assert_eq!(writer.seal(db(), parked.version, root(1)).await, Err(LogError::RootBeyondTail { end: Lsn(1) }),
            "two roots never claim one position");
        let restored = writer.seal(db(), parked.version, root(2)).await.unwrap();
        assert_eq!(restored.head, Head::Cold { root: Bytes::from_static(b"r"), through: Lsn(2) }, "a cold restore folds one record");
    }

    #[tokio::test]
    async fn a_successor_genesis_names_the_segment_it_continues_and_the_first_names_the_root() {
        let log = MemoryLog::default();
        let (writer, first, version) = awake(&log, WriterKey([1; 32])).await;
        let genesis = writer.genesis(first).await.unwrap();
        assert_eq!((genesis.base, genesis.predecessor), (Lsn(1), Predecessor::Root { digest: root_digest(b"empty"), through: Lsn(0) }));
        writer.append(first, Lsn(1), vec![Record::plain(Bytes::from_static(b"a"))]).await.unwrap();

        let moved = writer.seal(db(), version, Next::Hot { writer: WriterKey([1; 32]) }).await.unwrap();
        let Head::Hot { segment: second, .. } = moved.head else { panic!("a reseal installs a Hot head") };
        let genesis = writer.genesis(second).await.unwrap();
        assert_eq!((genesis.base, genesis.predecessor), (Lsn(2), Predecessor::Segment { id: first, end: Lsn(1) }));
        assert!(matches!(moved.head, Head::Hot { genesis: ref carried, .. } if *carried == genesis), "the head carries its segment's genesis");
        assert_eq!(genesis.members.len(), 3);
    }

    #[tokio::test]
    async fn only_the_writer_appends_and_only_until_the_segment_is_fenced() {
        let log = MemoryLog::default();
        let (writer, segment, _) = awake(&log, WriterKey([1; 32])).await;
        let other = log.as_writer(WriterKey([2; 32]));
        let record = || vec![Record::plain(Bytes::from_static(b"a"))];
        assert_eq!(other.append(segment, Lsn(1), record()).await, Err(LogError::Unauthorized));
        assert_eq!(writer.fence(segment).await, Ok(Lsn(0)));
        assert_eq!(writer.append(segment, Lsn(1), record()).await, Err(LogError::Fenced));
        assert!(writer.query(segment).await.unwrap().fenced);
    }

    #[tokio::test]
    async fn another_node_fences_or_seals_a_live_writer_only_after_its_silence() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, WriterKey([1; 32])).await;
        let other = log.as_writer(WriterKey([2; 32]));
        assert_eq!(other.fence(segment).await, Err(LogError::Unauthorized));
        assert_eq!(other.seal(db(), version, Next::Hot { writer: WriterKey([2; 32]) }).await.map(|_| ()), Err(LogError::Unauthorized));
        assert!(!writer.query(segment).await.unwrap().fenced);
        log.silence(WriterKey([1; 32]));
        let failed_over = other.seal(db(), version, Next::Hot { writer: WriterKey([2; 32]) }).await.unwrap();
        assert!(matches!(failed_over.head, Head::Hot { writer: WriterKey([2, ..]), .. }));
        assert!(writer.query(segment).await.unwrap().fenced);
    }
}

//! An in-memory reference of the [`Log`](crate::log::Log) contract, for control-plane tests only.
//!
//! This is **not** a second seal for production: nodes code against `Log`, and Logkeeper's phase 1+2 implementation
//! backs it (`TODO(r4-api)`: the Keepers-backed adapter lands with Logkeeper's crate). It models just what the control
//! plane's tests need to observe from SPEC r4 §2 and §3.2:
//! - heads are compare-and-set registers keyed by `(pool, db)`;
//! - a seal from `Hot{S, w}` fences `S` first, and only `w` or a sealer after `w`'s silence may fence (S1, S2);
//! - `Next::Cold` must carry `through` = the recovered end exactly (S6), `End` is terminal (S4);
//! - only the segment's writer key appends, contiguously, until the segment is fenced (L1).
//!
//! Each view ([`ReferenceLogs::view`]) acts as one node of one pool: its writer key is the caller's identity.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;

use crate::log::{DbId, Head, HeadVersion, Log, LogError, LogResult, Next, Query, SegmentId, Versioned, WriterKey};
use crate::{BoxFuture, Lsn, Page, PoolId, Record};

#[derive(Default)]
struct Segment {
    writer: Option<WriterKey>,
    base: u64,
    records: Vec<Record>,
    fenced: bool,
}

impl Segment {
    fn end(&self) -> u64 { self.base + self.records.len() as u64 - 1 }
    fn last_masking(&self, masking_base: u64) -> u64 {
        self.records.iter().enumerate().rev().find(|(_, record)| record.masking)
            .map_or(masking_base, |(index, _)| self.base + index as u64)
    }
}

#[derive(Default)]
struct State {
    heads: BTreeMap<(PoolId, DbId), Versioned>,
    segments: BTreeMap<SegmentId, Segment>,
    next_segment: u128,
    silent: BTreeSet<WriterKey>,
    /// Applied CASes, for tests that count decisions.
    cas: u64,
}

/// The shared state of every pool's heads and every segment.
#[derive(Clone, Default)]
pub struct ReferenceLogs {
    state: Arc<Mutex<State>>,
}

impl ReferenceLogs {
    pub fn new() -> Self { Self::default() }

    fn lock(&self) -> MutexGuard<'_, State> { self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) }

    /// The log as node `me` of `pool` sees it.
    pub fn view(&self, pool: PoolId, me: WriterKey) -> Arc<dyn Log> {
        Arc::new(ReferenceLog { logs: self.clone(), pool, me })
    }

    /// The keepers have not heard from `writer` for `q`: any in-scope node may now fence its segments.
    pub fn silence(&self, writer: WriterKey) { self.lock().silent.insert(writer); }

    /// How many head CASes applied.
    pub fn decisions(&self) -> u64 { self.lock().cas }

    /// The head of `db` in `pool`, without a view.
    pub fn peek(&self, pool: &PoolId, db: DbId) -> Option<Versioned> { self.lock().heads.get(&(pool.clone(), db)).cloned() }
}

struct ReferenceLog {
    logs: ReferenceLogs,
    pool: PoolId,
    me: WriterKey,
}

impl ReferenceLog {
    fn fence_locked(state: &mut State, me: WriterKey, segment: SegmentId) -> LogResult<u64> {
        let silent = state.silent.clone();
        let segment = state.segments.get_mut(&segment).ok_or(LogError::Unknown)?;
        let writer = segment.writer.ok_or(LogError::Unknown)?;
        if writer != me && !silent.contains(&writer) {
            // S1: keepers admit a fencer other than the writer only after `q` of the writer's silence.
            return Err(LogError::Unauthorized);
        }
        segment.fenced = true;
        Ok(segment.end())
    }
}

impl Log for ReferenceLog {
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        let head = self.logs.lock().heads.get(&(self.pool.clone(), db)).cloned();
        Box::pin(async move { head.ok_or(LogError::Unknown) })
    }

    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>> {
        let mut state = self.logs.lock();
        let key = (self.pool.clone(), db);
        let created = if state.heads.contains_key(&key) {
            Err(LogError::Exists)
        } else {
            let head = Versioned { version: HeadVersion(1), head: Head::Cold { root, through: Lsn(0) } };
            state.heads.insert(key, head.clone());
            state.cas += 1;
            Ok(head)
        };
        Box::pin(async move { created })
    }

    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        let sealed = (|| {
            let mut state = self.logs.lock();
            let key = (self.pool.clone(), db);
            let current = state.heads.get(&key).cloned().ok_or(LogError::Unknown)?;
            // S4: no seal from `End`.
            if matches!(current.head, Head::End { .. }) { return Err(LogError::Ended); }
            if current.version != expected { return Err(LogError::Moved { current }); }
            // S2 / S3: fence and recover, or take the root's end.
            let recovered = match &current.head {
                Head::Hot { segment, .. } => Self::fence_locked(&mut state, self.me, *segment)?,
                Head::Cold { through, .. } => through.0,
                Head::End { .. } => return Err(LogError::Ended),
            };
            // Prepare `next` (S5 to S7).
            let head = match next {
                Next::Hot { writer } => {
                    state.next_segment += 1;
                    let segment = SegmentId(state.next_segment);
                    state.segments.insert(segment, Segment { writer: Some(writer), base: recovered + 1, records: Vec::new(), fenced: false });
                    Head::Hot { segment, writer }
                }
                Next::Cold { root, through } => {
                    if through.0 != recovered { return Err(LogError::Behind { recovered: Lsn(recovered) }); }
                    Head::Cold { root, through }
                }
                Next::End { successor, lost } => Head::End { successor, lost },
            };
            // S8: the decision.
            let versioned = Versioned { version: HeadVersion(expected.0 + 1), head };
            state.heads.insert(key, versioned.clone());
            state.cas += 1;
            Ok(versioned)
        })();
        Box::pin(async move { sealed })
    }

    fn append(&self, segment: SegmentId, at: Lsn, records: Vec<Record>) -> BoxFuture<'_, LogResult<Lsn>> {
        let appended = (|| {
            let mut state = self.logs.lock();
            let segment = state.segments.get_mut(&segment).ok_or(LogError::Unknown)?;
            if segment.writer != Some(self.me) || segment.fenced { return Err(LogError::Fenced); }
            let next = segment.base + segment.records.len() as u64;
            if at.0 != next { return Err(LogError::Conflict { head: Lsn(next.saturating_sub(1)) }); }
            segment.records.extend(records);
            Ok(Lsn(segment.end()))
        })();
        Box::pin(async move { appended })
    }

    fn query(&self, segment: SegmentId) -> BoxFuture<'_, LogResult<Query>> {
        let state = self.logs.lock();
        let queried = state.segments.get(&segment).ok_or(LogError::Unknown).map(|segment| Query {
            fenced: segment.fenced,
            target: Lsn(segment.end()),
            commit: Lsn(segment.end()),
            last_masking: Lsn(segment.last_masking(0)),
        });
        Box::pin(async move { queried })
    }

    fn read(&self, segment: SegmentId, from: Lsn, max: usize) -> BoxFuture<'_, LogResult<Page>> {
        let state = self.logs.lock();
        let page = state.segments.get(&segment).ok_or(LogError::Unknown).map(|segment| Page {
            floor: Lsn(segment.base),
            head: Lsn(segment.end()),
            ended: segment.fenced,
            records: segment.records.iter().enumerate()
                .map(|(index, record)| (Lsn(segment.base + index as u64), record.bytes.clone()))
                .filter(|(at, _)| *at >= from)
                .take(max)
                .collect(),
        });
        Box::pin(async move { page })
    }

    fn fence(&self, segment: SegmentId) -> BoxFuture<'_, LogResult<Lsn>> {
        let fenced = Self::fence_locked(&mut self.logs.lock(), self.me, segment).map(Lsn);
        Box::pin(async move { fenced })
    }
}

//! Pool change sources and checks that can run with every database detached.

use std::{collections::BTreeMap, sync::Arc};

use logkeeper_contract::{BatchSeal, DbRef, EndCause, Head, Lsn, Predecessor, RootBasis, Scope, SegmentGenesis, SegmentRef, chain_base, root_digest};
use rtdb_log::{head_feed::HeadFeed, scoped_head::FrameTime, segment_continuity::{ContinuityRefusal, SegmentContinuation}};
pub use rtdb_log::scoped_head::HeadObservation;
pub use rtdb_log::head_feed::{ChangeKind, DeadlineDue, HeadChange, HeadFeedError, HeadFeedPage};
use logkeeper_proto::{BucketSummary, HintBucket, KeeperHint, hint_members_key};
use rtdb_store::{Tag, TaggedRead, directory::RegisterObjects};
use rtdb_types::{Result, feed_key::FeedInterval, writer_seal::VerifiedSeal};

#[async_trait::async_trait]
pub trait KeeperWatch: Send + Sync {
    async fn watch_keepers(&self, now: u64) -> Result<Vec<PoolKeeperId>>;

    async fn watch_keeper_tail(&self, scope: &Scope, keeper: PoolKeeperId)
        -> logkeeper_contract::ReadResult<KeeperWatchCursor>;

    async fn watch_advances(
        &self, scope: &Scope, keeper: PoolKeeperId, intervals: &[KeeperWatchInterval], limit: usize,
    ) -> std::result::Result<Vec<KeeperWatchPage>, KeeperWatchError>;
}

pub struct PoolWatchLog {
    head_changes: Arc<HeadFeed>,
    log: rtdb_log::PoolLog,
}

impl PoolWatchLog {
    pub(crate) fn new(log: rtdb_log::PoolLog, head_changes: Arc<HeadFeed>) -> Self {
        Self { head_changes, log }
    }

    pub fn scope(&self) -> &Scope { &self.log.scope }

    pub async fn heads(&self, intervals: &[FeedInterval], cursors: &BTreeMap<String, u64>, limit: usize)
        -> std::result::Result<Vec<HeadFeedPage>, HeadFeedError>
    {
        self.head_changes.pages(&self.log.scope, intervals, cursors, limit).await
    }

    pub async fn heads_for_key(&self, interval: &FeedInterval, cursors: &BTreeMap<String, u64>, limit: usize)
        -> std::result::Result<Vec<HeadFeedPage>, HeadFeedError>
    {
        self.head_changes.key_pages(&self.log.scope, interval, cursors, limit).await
    }

    pub async fn head_tails(&self, intervals: &[FeedInterval]) -> std::result::Result<Vec<(String, u64)>, HeadFeedError> {
        self.head_changes.tails(&self.log.scope, intervals).await
    }

    pub fn verify_head(&self, address: &DbRef, observed: &HeadObservation) -> bool {
        let db = rtdb_types::log_address::database(address);
        let log = self.log.database(db);
        &log.db == address && log.check_head(&observed.head.value).is_ok()
            && match &observed.head.value {
                Head::Hot { segment, writer, genesis } => {
                    genesis.well_formed() && genesis.db == *address && genesis.id() == *segment && genesis.writer == *writer
                        && self.verify_genesis(genesis)
                }
                _ => true,
            }
    }

    pub fn verify_genesis(&self, genesis: &SegmentGenesis) -> bool {
        if !genesis.well_formed() || genesis.db.cell != self.log.scope.cell || genesis.db.pool != self.log.scope.pool {
            return false;
        }
        let verifier = self.log.verifier.as_ref();
        match &genesis.predecessor {
            Predecessor::Empty => true,
            Predecessor::Checkpoint(checkpoint) => checkpoint.verify_evidence(verifier).is_ok(),
            Predecessor::Root { through, chain, basis, .. } => {
                basis.check(&genesis.db, *through, chain, genesis.masking_base, None, verifier, None).is_ok()
            }
            Predecessor::Segment { id, base, members, end, chain, seal, fence, checkpoint } => {
                base.0.checked_sub(1).is_some_and(|before| {
                    fence.check_for(*id, Lsn(before), members, verifier).ok() == Some((*end, *chain, true))
                }) && seal.as_ref().is_none_or(|seal| seal.last == *end && seal.chain == *chain)
                    && checkpoint.as_ref().is_none_or(|checkpoint| checkpoint.verify_evidence(verifier).is_ok())
            }
        }
    }

    pub fn links_head(
        &self, previous: Option<Head>, last: Option<(SegmentGenesis, BatchSeal)>, next: &Head, kind: ChangeKind,
    ) -> std::result::Result<bool, IncompleteHistory> {
        if kind == ChangeKind::Lost { return Ok(true); }
        if let Some(Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, last_masking }, root, basis })) = &previous
            && let Head::End { end, root: ended_root, chain: ended_chain, basis: ended_basis, last_masking: ended_masking,
                cause: EndCause::Split { .. } } = next
            && (end != through || ended_root.as_ref() != Some(root) || ended_chain != chain
                || ended_basis != basis || ended_masking != last_masking)
        {
            return Err(IncompleteHistory);
        }
        if let Some(Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, root, basis })) = &previous
            && let Head::Hot { genesis, .. } = next
        {
            let linked = match &genesis.predecessor {
                Predecessor::Empty => matches!(basis, RootBasis::Empty),
                Predecessor::Checkpoint(checkpoint) => basis.checkpoint() == Some(checkpoint.as_ref()),
                Predecessor::Root { digest, through: cut, chain: digest_chain, basis: previous_basis } =>
                    *digest == root_digest(root) && cut == through && digest_chain == chain && previous_basis == basis,
                Predecessor::Segment { .. } => false,
            };
            if !linked { return Err(IncompleteHistory); }
        }
        if let Some(Head::Hot { genesis: previous, .. }) = &previous {
            let point = match next {
                Head::Hot { genesis, .. } if matches!(&genesis.predecessor, Predecessor::Segment { .. }) => {
                    let held = last.as_ref().filter(|(genesis, _)| genesis.id() == previous.id()).map(|(_, seal)| seal);
                    match genesis.continuation_of(previous, held, Some(self.log.verifier.as_ref())) {
                        Ok(end) => Some((end.last, end.chain)),
                        Err(ContinuityRefusal::HeldBehind) => return Ok(false),
                        Err(_) => return Err(IncompleteHistory),
                    }
                }
                Head::Hot { .. } => return Err(IncompleteHistory),
                Head::Cold(..) | Head::End { .. } => next.checkpoint()
                    .filter(|cp| cp.genesis().id() == previous.id()).map(|cp| (cp.through, cp.chain)),
            };
            if let Some((through, chain)) = point {
                let before = last.as_ref().filter(|(genesis, _)| genesis.id() == previous.id())
                    .map_or((previous.predecessor_end(), chain_base(previous.id())), |(_, seal)| (seal.last, seal.chain));
                if before.0 < through { return Ok(false); }
                if before != (through, chain) { return Err(IncompleteHistory); }
            }
        }
        if let Some((_, seal)) = last {
            if next.recorded() < seal.commit.min(seal.last) { return Err(IncompleteHistory); }
        }
        Ok(true)
    }

    pub fn verify_keeper_entry(&self, entry: &KeeperWatchEntry) -> bool {
        let genesis = &entry.genesis;
        entry.feed_key.as_ref() == genesis.feed_key.as_bytes()
            && self.verify_genesis(genesis)
            && VerifiedSeal::verify(genesis, &entry.seal).is_ok()
    }

    pub async fn current_head(&self, address: &DbRef) -> Result<HeadObservation> {
        let log = self.log.database(rtdb_types::log_address::database(address));
        log.observe_head().await.map_err(rtdb_log::log_error)
    }

    pub fn restore_seal(&self, address: &DbRef, observed: &HeadObservation, detail: &[u8]) -> Result<rtdb_types::writer_seal::WriterSeal> {
        let invalid = || rtdb_types::Anomaly::fault("rtdb/restore-evidence", "A restore feed entry lacks its parked cut");
        let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, .. }) = &observed.head.value else { return Err(invalid()) };
        let frame = observed.cut.frame_digest.ok_or_else(invalid)?;
        rtdb_writer::RecordedRestore::from_feed(detail, address, observed.writer_epoch, *through, *chain, frame)
    }

    pub async fn time_at(&self, genesis: &SegmentGenesis, before: Lsn, at: Lsn) -> Result<WatchTime> {
        let log = self.log.database(rtdb_types::log_address::database(&genesis.db));
        let segment = SegmentRef::new(genesis.clone());
        let floor = before.max(genesis.predecessor_end());
        let mut through = at;
        while through > floor {
            let from = Lsn((floor.0 + 1).max(through.0.saturating_sub(31)));
            let count = (through.0 - from.0 + 1) as usize;
            let mut records = match log.segments.read(&segment, from, count).await {
                Ok(page) => page.records,
                Err(logkeeper_contract::Refusal::NotFound | logkeeper_contract::Refusal::Punctured
                    | logkeeper_contract::Refusal::Trimmed { .. }) => return Ok(WatchTime::Missing),
                Err(error) => return Err(rtdb_log::log_anomaly(error)),
            };
            if records.len() != count || records.last().is_none_or(|(position, _)| *position != through) {
                records = match log.segments.read(&segment, through, 1).await {
                    Ok(page) if page.records.first().is_some_and(|(position, _)| *position == through) => page.records,
                    Ok(_) | Err(logkeeper_contract::Refusal::NotFound | logkeeper_contract::Refusal::Punctured
                        | logkeeper_contract::Refusal::Trimmed { .. }) => return Ok(WatchTime::Missing),
                    Err(error) => return Err(rtdb_log::log_anomaly(error)),
                };
            }
            through = Lsn(records[0].0.0 - 1);
            for (at, record) in records.iter().rev() {
                let batch = log.segments.plain_batch(&segment, *at).await.map_err(rtdb_log::log_anomaly)?;
                rtdb_log::segment_log::commitment::verify_opening(&segment, *at, record, &batch)?;
                let (_, time) = rtdb_tx::log_entry::frame_evidence(&record.bytes)?;
                if let FrameTime::Batch(time) = time { return Ok(WatchTime::Batch(time)); }
            }
        }
        Ok(if floor == before { WatchTime::NoBatch } else { WatchTime::Missing })
    }

}

pub enum WatchTime {
    Batch(i64),
    NoBatch,
    Missing,
}

#[derive(Clone, Copy)]
pub struct KeeperWatchCursor {
    pub generation: u128,
    pub sequence: u64,
}

pub struct KeeperWatchInterval {
    pub range: FeedInterval,
    pub cursor: Option<(FeedInterval, KeeperWatchCursor)>,
}

pub struct KeeperWatchEntry {
    pub sequence: u64,
    pub feed_key: bytes::Bytes,
    pub genesis: Arc<SegmentGenesis>,
    pub seal: logkeeper_contract::BatchSeal,
    pub encoded_bytes: usize,
}

pub struct KeeperWatchPage {
    pub entries: Vec<KeeperWatchEntry>,
    pub next: KeeperWatchCursor,
}

pub enum KeeperWatchError {
    Retired { interval: FeedInterval, floor: KeeperWatchCursor },
    Refused(logkeeper_contract::Refusal),
}

pub use logkeeper_contract::KeeperId as PoolKeeperId;

#[derive(Default)]
pub(crate) struct KeeperMembership {
    snapshot: tokio::sync::Mutex<KeeperSnapshot>,
}

#[derive(Default)]
struct KeeperSnapshot {
    observed_at: Option<u64>,
    buckets: BTreeMap<String, (Tag, Arc<BucketSummary>)>,
    members: BTreeMap<u128, KeeperHint>,
}

impl KeeperMembership {
    pub(crate) async fn live(
        &self, store: &RegisterObjects, discovery: &logkeeper::HintDiscovery, cell: &str,
        zones: &rtdb_log::keeper::Zones, now: u64,
    ) -> Result<Vec<PoolKeeperId>> {
        let mut held = self.snapshot.lock().await;
        if held.observed_at.is_none_or(|observed| now < observed || now - observed >= crate::KEEPER_HINTS_EVERY.as_millis() as u64) {
            let refreshed = held.refresh(store, cell, zones, now).await?;
            discovery.learn(refreshed.members.values().filter(|hint| hint.live(now)).cloned());
            *held = refreshed;
        }
        Ok(held.members.values().filter(|hint| hint.live(now)).map(|hint| hint.keeper).collect())
    }
}

impl KeeperSnapshot {
    async fn refresh(
        &self, store: &RegisterObjects, cell: &str, zones: &rtdb_log::keeper::Zones, now: u64,
    ) -> Result<Self> {
        let unavailable = || rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.multi/keeper-hints",
            "A pool watch could not read the keeper directory");
        let mut buckets = BTreeMap::new();
        let mut members = BTreeMap::new();
        for zone in zones.names() {
            let mut visit = vec![HintBucket::ROOT];
            while let Some(bucket) = visit.pop() {
                let key = hint_members_key(cell, zone, bucket);
                let held = match self.buckets.get(&key) {
                    Some(previous) => match store.read_tagged(&key, &previous.0).await? {
                        TaggedRead::Unchanged => Some(previous.clone()),
                        TaggedRead::Changed(bytes, tag) => Some((tag, Arc::new(BucketSummary::decode(&bytes).ok_or_else(unavailable)?))),
                        TaggedRead::Missing => None,
                    },
                    None => store.get_tagged(&key).await?.map(|(bytes, tag)| {
                        Ok::<_, rtdb_types::Anomaly>((tag, Arc::new(BucketSummary::decode(&bytes).ok_or_else(unavailable)?)))
                    }).transpose()?,
                };
                let Some((tag, summary)) = held else {
                    if bucket == HintBucket::ROOT { continue; }
                    return Err(unavailable());
                };
                match summary.as_ref() {
                    BucketSummary::Split { depth } if *depth == bucket.depth() => {
                        visit.push(bucket.child(false).ok_or_else(unavailable)?);
                        visit.push(bucket.child(true).ok_or_else(unavailable)?);
                    }
                    BucketSummary::Leaf(leaf) => {
                        members.extend(leaf.hints.iter().cloned().map(|hint| (hint.keeper.0, hint)));
                    }
                    _ => return Err(unavailable()),
                }
                buckets.insert(key, (tag, summary));
            }
        }
        Ok(Self { observed_at: Some(now), buckets, members })
    }
}

pub(crate) async fn advances(
    log: &dyn logkeeper_contract::PoolFeed, scope: &Scope, keeper: PoolKeeperId,
    intervals: &[KeeperWatchInterval], limit: usize,
) -> std::result::Result<Vec<KeeperWatchPage>, KeeperWatchError> {
    use logkeeper_contract::{AdvanceCursor, AdvanceInterval, FeedKey, FeedKeyRange, Refusal};
    let invalid = || KeeperWatchError::Refused(Refusal::InvalidBasis);
    let range = |interval: &FeedInterval| -> std::result::Result<FeedKeyRange, KeeperWatchError> {
        let start = FeedKey::new(interval.start.clone()).ok_or_else(invalid)?;
        let end = interval.end.as_ref().map(|end| FeedKey::new(end.clone()).ok_or_else(invalid)).transpose()?;
        Ok(FeedKeyRange { start, end })
    };
    let intervals = intervals.iter().map(|interval| {
        let cursor = interval.cursor.as_ref().map(|(covered, cursor)| -> std::result::Result<AdvanceCursor, KeeperWatchError> {
            Ok(AdvanceCursor {
                generation: cursor.generation,
                sequence: cursor.sequence, scope: scope.clone(), range: range(covered)?,
            })
        }).transpose()?;
        Ok(AdvanceInterval { range: range(&interval.range)?, cursor })
    }).collect::<std::result::Result<Vec<_>, KeeperWatchError>>()?;
    let advances = log.advances(keeper, scope, &intervals, limit).await.map_err(|error| match error {
        Refusal::CursorExpired { interval, floor }
            if floor.scope == *scope && intervals.get(interval as usize).is_some_and(|request| request.range == floor.range) =>
        {
            KeeperWatchError::Retired {
                interval: FeedInterval {
                    start: floor.range.start.as_bytes().to_vec(),
                    end: floor.range.end.as_ref().map(|end| end.as_bytes().to_vec()),
                },
                floor: KeeperWatchCursor { generation: floor.generation, sequence: floor.sequence },
            }
        }
        Refusal::CursorExpired { .. } => KeeperWatchError::Refused(Refusal::Corrupted),
        error => KeeperWatchError::Refused(error),
    })?;
    Ok(advances.pages.into_iter().map(|page| KeeperWatchPage {
        entries: page.entries.into_iter().map(|entry| KeeperWatchEntry {
            encoded_bytes: entry.genesis.bytes().len() + entry.feed_key.as_bytes().len() + logkeeper_contract::BATCH_SEAL_BYTES,
            sequence: entry.sequence, feed_key: entry.feed_key.into(), genesis: entry.genesis, seal: entry.seal,
        }).collect(),
        next: KeeperWatchCursor { generation: page.next.generation, sequence: page.next.sequence },
    }).collect())
}

pub(crate) async fn keeper_tail(
    log: &dyn logkeeper_contract::PoolFeed, scope: &Scope, keeper: PoolKeeperId,
) -> logkeeper_contract::ReadResult<KeeperWatchCursor> {
    use logkeeper_contract::{AdvanceInterval, FeedKey, FeedKeyRange, Refusal};

    // The scope sequence is the next cursor of an empty page. RTDB birth keys are nonempty,
    // so the interval containing only the empty key reaches the tail without fetching any records.
    let range = FeedKeyRange {
        start: FeedKey::default(),
        end: Some(FeedKey::new(bytes::Bytes::from_static(&[0])).ok_or(Refusal::InvalidBasis)?),
    };
    let mut probe = AdvanceInterval { range, cursor: None };
    for _ in 0..3 {
        match log.advances(keeper, scope, std::slice::from_ref(&probe), 1).await {
            Ok(advances) => {
                let [page] = advances.pages.as_slice() else { return Err(Refusal::Corrupted); };
                if !page.entries.is_empty() { return Err(Refusal::Corrupted); }
                return Ok(KeeperWatchCursor { generation: page.next.generation, sequence: page.next.sequence });
            }
            Err(Refusal::CursorExpired { interval: 0, floor }) if floor.scope == *scope && floor.range == probe.range => {
                probe.cursor = Some(floor);
            }
            Err(error) => return Err(error),
        }
    }
    Err(Refusal::Busy)
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{AdvanceInterval, AdvancePage, Advances, BoxFuture, CellId, PoolFeed, PoolId, ReadResult, Refusal};

    struct RetainedKeeper;

    impl PoolFeed for RetainedKeeper {
        fn advances<'a>(
            &'a self, _: PoolKeeperId, scope: &'a Scope, intervals: &'a [AdvanceInterval], limit: usize,
        ) -> BoxFuture<'a, ReadResult<Advances>> {
            Box::pin(async move {
                assert_eq!(limit, 1);
                assert_eq!(intervals.len(), 1);
                let probe = &intervals[0];
                assert_eq!(probe.range.start.as_bytes(), b"");
                assert_eq!(probe.range.end.as_ref().unwrap().as_bytes(), &[0]);
                let Some(mut next) = probe.cursor.clone() else {
                    return Err(Refusal::CursorExpired { interval: 0, floor: logkeeper_contract::AdvanceCursor {
                        generation: 23, sequence: 45, scope: scope.clone(), range: probe.range.clone(),
                    } });
                };
                assert_eq!(next.sequence, 45);
                assert_eq!(next.generation, 23);
                assert_eq!(&next.scope, scope);
                next.sequence = 900;
                Ok(Advances { pages: vec![AdvancePage { entries: Vec::new(), next }] })
            })
        }
    }

    #[tokio::test]
    async fn feed_position_probes_the_current_keeper_tail_after_retention() {
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let cursor = keeper_tail(&RetainedKeeper, &scope, PoolKeeperId(1)).await.unwrap();
        assert_eq!((cursor.generation, cursor.sequence), (23, 900));
    }

    #[tokio::test]
    async fn keeper_gaps_identify_only_the_refused_interval() {
        struct GapKeeper;
        impl PoolFeed for GapKeeper {
            fn advances<'a>(
                &'a self, _: PoolKeeperId, scope: &'a Scope, intervals: &'a [AdvanceInterval], _: usize,
            ) -> BoxFuture<'a, ReadResult<Advances>> {
                Box::pin(async move {
                    Err(Refusal::CursorExpired {
                        interval: 1,
                        floor: logkeeper_contract::AdvanceCursor {
                            generation: 52, sequence: 91, scope: scope.clone(), range: intervals[1].range.clone(),
                        },
                    })
                })
            }
        }
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let requested = [
            KeeperWatchInterval { range: FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) }, cursor: None },
            KeeperWatchInterval { range: FeedInterval { start: b"x".to_vec(), end: Some(b"y".to_vec()) }, cursor: None },
        ];
        let result = advances(&GapKeeper, &scope, PoolKeeperId(1), &requested, 64).await;
        let Err(KeeperWatchError::Retired { interval, floor }) = result else { panic!("expected an interval gap") };
        assert_eq!(interval, requested[1].range);
        assert_eq!((floor.generation, floor.sequence), (52, 91));
    }

    #[tokio::test]
    async fn pool_watch_refuses_a_roll_with_a_different_predecessor_roster() {
        use bytes::Bytes;
        use rtdb_store::directory::{Pool, RegisterObjects};
        use rtdb_testkit::{cell::{FakeStorage, SharedLog, wake_as}, memory_store::MemoryStore};

        let log = SharedLog::default().as_writer([1; 32])
            .pool_log(&Pool::new("pool"), &FakeStorage::default());
        let db = log.database(uuid::Uuid::from_u128(1));
        let created = db.heads.birth(&db.db, logkeeper_contract::Birth::empty(db.db.db, Bytes::from_static(b"empty"))).await.unwrap();
        let (previous, _prior_writer) = wake_as(&db, created.version).await;
        let (next, _successor_writer) = wake_as(&db, previous.version).await;
        let registers = Arc::new(crate::HeadRegisters(RegisterObjects::new(Arc::new(MemoryStore::default()))));
        let watch = PoolWatchLog { head_changes: Arc::new(HeadFeed::new(registers)), log };
        assert!(watch.links_head(Some(previous.value.clone()), None, &next.value, ChangeKind::Continued).unwrap());

        let mut genesis = next.value.segment().unwrap().genesis;
        let Predecessor::Segment { members, .. } = &mut genesis.predecessor else { unreachable!() };
        members[0].zone = logkeeper_contract::Zone::new("wrong-zone").unwrap();
        assert!(matches!(watch.links_head(Some(previous.value), None, &Head::hot(genesis), ChangeKind::Continued),
            Err(IncompleteHistory)));
    }
}

pub mod page;

#[derive(Debug)]
pub struct IncompleteHistory;

#[derive(Debug, PartialEq, Eq)]
pub enum SealStep { Wait, Duplicate, Advance }

pub fn seal_step(
    current: Option<Head>, prior: Option<(SegmentGenesis, BatchSeal)>, entry: &KeeperWatchEntry,
) -> std::result::Result<SealStep, IncompleteHistory> {
    let genesis = &entry.genesis;
    let seal = &entry.seal;
    if matches!(&current, Some(Head::End { cause: EndCause::Lost { .. }, .. })) {
        return Ok(SealStep::Duplicate);
    }
    if !matches!(&current, Some(Head::Hot { segment, .. }) if *segment == genesis.id()) {
        return Ok(if current.as_ref().is_some_and(|head| head.recorded() >= seal.last) {
            SealStep::Duplicate
        } else {
            SealStep::Wait
        });
    }
    if let Some((_, before)) = prior.filter(|(previous, _)| previous.id() == genesis.id()) {
        if seal.reseals(&before) {
            return Ok(if seal.commit > before.commit { SealStep::Advance } else { SealStep::Duplicate });
        }
        if seal.last <= before.previous_last { return Ok(SealStep::Duplicate); }
        if seal.links_onto(&before) { return Ok(SealStep::Advance); }
        if seal.previous_last > before.last { return Ok(SealStep::Wait); }
        return Err(IncompleteHistory);
    }
    if seal.previous_last == genesis.predecessor_end() && seal.previous == chain_base(genesis.id()) {
        Ok(SealStep::Advance)
    } else {
        Ok(SealStep::Wait)
    }
}

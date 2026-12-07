//! Pool change sources and checks that can run with every database detached.

use std::{collections::BTreeMap, sync::Arc};

use logkeeper_contract::{AdvanceReplayPage, AdvanceReplayPoint, AdvanceVector, AdvanceRouting, AdvanceStream, OwnerRoute, BatchSeal, FeedKeyRange, OwnerCursor, DbRef, EndCause, Head, Lsn, Predecessor, ReadResult, Refusal, RootBasis, Scope, SegmentGenesis, SegmentRef, chain_base, root_digest};
use rtdb_log::{head_feed::HeadFeed, frame_header::FrameHeader, segment_continuity::{ContinuityRefusal, SegmentContinuation}};
use rtdb_log::head_feed::{HeadReplayPage, HeadReplayPlan, HeadReplayPoint, HeadReplayTail, HeadSnapshotCursor, HeadSnapshotPage};
pub use rtdb_log::scoped_head::HeadObservation;
pub use rtdb_log::head_feed::{ChangeKind, DeadlineDue, HeadChange, HeadFeedError, HeadFeedPage};
use {rtdb_value::error::Result, rtdb_log::{feed_key::FeedInterval, writer_seal::{BatchEnd, VerifiedSeal}}};

#[async_trait::async_trait]
pub trait KeeperWatch: Send + Sync {
    async fn watch_routes(&self, scope: &Scope, interval: &FeedKeyRange, held: &[AdvanceStream])
        -> logkeeper_contract::ReadResult<AdvanceRouting>;

    async fn watch_owner_tail(&self, route: &OwnerRoute, view: u64)
        -> logkeeper_contract::ReadResult<OwnerCursor>;

    async fn watch_advances(
        &self, route: &OwnerRoute, cursor: Option<&OwnerCursor>, delivered: Option<&AdvanceVector>,
        interval: &FeedKeyRange, limit: usize, view: u64,
    ) -> logkeeper_contract::ReadResult<KeeperWatchPage>;

    async fn watch_replay_vector(&self, cursor: &OwnerCursor) -> logkeeper_contract::ReadResult<AdvanceVector>;

    async fn watch_replay(
        &self, route: &OwnerRoute, view: u64, interval: &FeedKeyRange,
        after: &AdvanceVector, through: &AdvanceVector, point: Option<AdvanceReplayPoint>, limit: usize,
    ) -> logkeeper_contract::ReadResult<AdvanceReplayPage>;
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

    pub async fn head_tails(&self, intervals: &[FeedInterval]) -> std::result::Result<Vec<HeadReplayTail>, HeadFeedError> {
        self.head_changes.sample(&self.log.scope, intervals).await
    }

    pub async fn snapshot_heads(&self, interval: &FeedInterval, after: Option<&HeadSnapshotCursor>, limit: usize)
        -> std::result::Result<HeadSnapshotPage, HeadFeedError>
    {
        self.head_changes.snapshot_heads(&self.log.scope, interval, after, limit).await
    }

    pub async fn plan_head_replay(&self, interval: &FeedInterval, after: &BTreeMap<String, u64>, through: &[HeadReplayTail])
        -> std::result::Result<HeadReplayPlan, HeadFeedError>
    {
        self.head_changes.plan_replay(&self.log.scope, interval, after, through).await
    }

    pub async fn read_head_replay(&self, interval: &FeedInterval, plan: &HeadReplayPlan, after: Option<HeadReplayPoint>, limit: usize)
        -> std::result::Result<HeadReplayPage, HeadFeedError>
    {
        self.head_changes.read_replay(&self.log.scope, interval, plan, after, limit).await
    }

    pub fn verify_head(&self, address: &DbRef, observed: &HeadObservation) -> bool {
        let db = rtdb_log::log_address::database(address);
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

    pub async fn check_seal_step(
        &self, current: Option<Head>, prior: Option<(SegmentGenesis, BatchSeal)>, entry: &KeeperWatchEntry,
    ) -> ReadResult<SealStep> {
        if !self.verify_keeper_entry(entry) { return Err(Refusal::Corrupted); }
        let genesis = &entry.genesis;
        let same_segment = matches!(&current, Some(Head::Hot { segment, .. }) if *segment == genesis.id());
        let held = prior.as_ref().filter(|(previous, _)| previous.id() == genesis.id()).map(|(_, seal)| *seal);
        let step = seal_step(current, prior, entry).map_err(|_| Refusal::Corrupted)?;
        if step != SealStep::Wait || !same_segment {
            return Ok(step);
        }

        let mut end = match held {
            Some(seal) => VerifiedSeal::verify(genesis, &seal).map_err(|_| Refusal::Corrupted)?.end(),
            None => BatchEnd::genesis(genesis),
        };
        let next = &entry.seal;
        if end.last >= next.previous_last {
            return Err(Refusal::Corrupted);
        }
        let log = self.log.database(rtdb_log::log_address::database(&genesis.db));
        let segment = SegmentRef::new(genesis.as_ref().clone());
        // Keeper replay can advance the owner cursor past seals the database cursor never saw.
        loop {
            let page = match log.segments.seals_after(&segment, end.last, 64).await {
                Ok(page) if !page.is_empty() => page,
                Ok(_) | Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => return Ok(SealStep::Wait),
                Err(error) => return Err(error),
            };
            for seal in page {
                if seal.previous_last != end.last || seal.previous != end.chain || seal.last > next.previous_last {
                    return Err(Refusal::Corrupted);
                }
                end = VerifiedSeal::verify(genesis, &seal).map_err(|_| Refusal::Corrupted)?.end();
                if end.last == next.previous_last {
                    return if next.links_onto(&seal) { Ok(SealStep::Advance) } else { Err(Refusal::Corrupted) };
                }
            }
        }
    }

    pub async fn current_head(&self, address: &DbRef) -> Result<HeadObservation> {
        let log = self.log.database(rtdb_log::log_address::database(address));
        log.observe_head().await.map_err(rtdb_log::log_error)
    }

    pub fn restore_seal(&self, address: &DbRef, observed: &HeadObservation, detail: &[u8]) -> Result<rtdb_log::writer_seal::WriterSeal> {
        let invalid = || rtdb_value::error::Anomaly::fault("rtdb/restore-evidence", "A restore feed entry lacks its parked cut");
        let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, .. }) = &observed.head.value else { return Err(invalid()) };
        let frame = observed.cut.frame_digest.ok_or_else(invalid)?;
        rtdb_writer::RecordedRestore::from_feed(detail, address, observed.writer_epoch, *through, *chain, frame)
    }

    pub async fn time_at(&self, genesis: &SegmentGenesis, before: Lsn, at: Lsn) -> Result<WatchTime> {
        let log = self.log.database(rtdb_log::log_address::database(&genesis.db));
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
                let frame = rtdb_log::segment_log::commitment::verify_opening(&segment, *at, record, &batch)?;
                if let FrameHeader::Continuing(header) = &frame.opening.header
                    && let Some(time) = header.system_time()
                {
                    return Ok(WatchTime::Batch(time.0));
                }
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

pub struct KeeperWatchEntry {
    pub sequence: u64,
    pub feed_key: bytes::Bytes,
    pub genesis: Arc<SegmentGenesis>,
    pub seal: logkeeper_contract::BatchSeal,
    pub encoded_bytes: usize,
}

pub struct KeeperWatchPage {
    pub entries: Vec<KeeperWatchEntry>,
    pub next: OwnerCursor,
    pub successors: Vec<OwnerCursor>,
}

pub mod page;
pub mod row_feed;

#[derive(Debug)]
pub struct IncompleteHistory;

#[derive(Debug, PartialEq, Eq)]
pub enum SealStep { Wait, Duplicate, Advance }

fn seal_step(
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
        // The same segment, end and commit is already reflected in the held cut.
        if seal.reseals(&before) {
            return Ok(if seal.commit > before.commit { SealStep::Advance } else { SealStep::Duplicate });
        }
        if seal.links_onto(&before) { return Ok(SealStep::Advance); }
        if seal.last < before.previous_last || seal.last == before.previous_last && seal.chain == before.previous {
            return Ok(SealStep::Duplicate);
        }
        if seal.previous_last > before.last { return Ok(SealStep::Wait); }
        return Err(IncompleteHistory);
    }
    if seal.previous_last == genesis.predecessor_end() && seal.previous == chain_base(genesis.id()) {
        Ok(SealStep::Advance)
    } else {
        Ok(SealStep::Wait)
    }
}

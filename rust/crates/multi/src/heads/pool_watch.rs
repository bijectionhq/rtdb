use std::{collections::{BTreeMap, BTreeSet, VecDeque}, future::Future, time::Duration};

use tokio::sync::Notify;

use logkeeper_contract::{
    BatchSeal, CheckpointEvidence, DbId, DbRef, EndCause, HeadVersion, Lsn, PoolId, Predecessor, RootBasis, SegmentGenesis,
    Versioned, chain_base, root_digest,
};
use rtdb_adapter_server::protocol::seal_evidence::{continues, decode, verify};
use rtdb_log::scoped_head::HeadObservation;
use rtdb_cell::pool_watch::{
    ChangeKind, DeadlineDue, HeadChange, HeadFeedError, KeeperWatchCursor, KeeperWatchEntry, KeeperWatchError, KeeperWatchInterval,
    PoolKeeperId, PoolWatchLog, WatchTime,
};
use rtdb_session::auth::{Clock, VerifiedWorkloadGrant};
use rtdb_store::directory::registers::suspension::{SuspensionRecord, SuspensionRegisters};
use rtdb_types::{capability::Target, feed_key::FeedInterval};
use rtdb_session::auth::CapabilityAdmission;

use rtdb_types::writer_seal::WriterSeal;

use super::*;

const PER_SOURCE: usize = 8;
const PAGE_LIMIT: usize = 32;
const MAX_WAIT_MILLIS: u32 = 30_000;
const REMOTE_RECHECK: Duration = Duration::from_millis(250);

pub(super) struct PoolWatch {
    pub(super) pool: Pool,
    pub(super) clock: &'static dyn rtdb_types::HostClock,
    pub(super) roots: grant_roots::RootFollower,
}

impl NodeHeads {
    pub(crate) fn attach_pool_watch(
        &self, pool: Pool, clock: &'static dyn rtdb_types::HostClock,
        due_keys: rtdb_keys::storage::crypt::due_signing::DueSigningKeys,
    ) {
        let roots = grant_roots::RootFollower::new(clock, due_keys);
        let _ = self.pool_watch.set(PoolWatch { pool, clock, roots });
    }
}

enum Entry {
    Head(HeadChange),
    Seal(KeeperWatchEntry),
}

impl Entry {
    fn address(&self) -> &DbRef {
        match self { Self::Head(change) => &change.db, Self::Seal(change) => &change.genesis.db }
    }

    fn key(&self) -> &Bytes {
        match self { Self::Head(change) => &change.feed_key, Self::Seal(change) => &change.feed_key }
    }

    fn sequence(&self) -> u64 {
        match self { Self::Head(change) => change.sequence, Self::Seal(change) => change.sequence }
    }
}

enum Position {
    Head(proto::HeadFeedCursor),
    Keeper {
        held: Option<proto::KeeperFeedCursor>,
        complete: proto::KeeperFeedCursor,
    },
}

struct Source {
    position: Position,
    entries: VecDeque<Entry>,
}

impl Source {
    fn advance(&mut self, sequence: u64) {
        self.entries.pop_front();
        match &mut self.position {
            Position::Head(cursor) => cursor.sequence = sequence,
            Position::Keeper { held, complete } => {
                *held = Some(if self.entries.is_empty() {
                    complete.clone()
                } else {
                    proto::KeeperFeedCursor { sequence, ..complete.clone() }
                });
            }
        }
    }

    fn append_position(self, output: &mut proto::PoolWatchPosition) {
        match self.position {
            Position::Head(cursor) => output.head_shards.push(cursor),
            Position::Keeper { held, complete } => {
                if self.entries.is_empty() {
                    output.keeper_streams.push(complete);
                } else {
                    output.keeper_streams.extend(held);
                }
            }
        }
    }
}

impl PoolWatch {
    pub(super) async fn position(
        &self, node: &NodeHeads, principal: &Principal, request: proto::FeedPositionRequest,
    ) -> Reply<proto::PoolWatchPosition> {
        let ranges: Vec<_> = request.intervals.iter().map(interval).collect();
        let grant = principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
        let capability = self.admit(node, grant, &request.pool, &ranges, Target::Feed(&ranges)).await?;
        let log = PoolWatchLog::open(node.logs.as_ref(), &self.pool).map_err(|error| refusal(&error))?
            .ok_or(Reason::Unavailable(Empty {}))?;
        let heads = log.head_tails(&ranges).await.map_err(head_feed_refusal)?;
        let keepers = self.keepers(node).await?;
        let keepers = stream::iter(keepers)
            .map(|keeper| {
                let scope = log.scope();
                async move {
                    let cursor = node.logs.watch_keeper_tail(scope, PoolKeeperId(keeper)).await
                        .map_err(|error| refusal(&log_error(error)))?;
                    Ok((Bytes::copy_from_slice(&keeper.to_be_bytes()), cursor))
                }
            }).buffered(IN_FLIGHT).collect::<Vec<Reply<_>>>().await;
        let mut keeper_streams = Vec::new();
        for keeper in keepers {
            let (id, cursor) = keeper?;
            keeper_streams.extend(ranges.iter().map(|range| keeper_cursor(&id, range, &cursor)));
        }
        capability.check((&self.clock).now()).map_err(|error| refusal(&error))?;
        Ok(proto::PoolWatchPosition {
            cell: node.cell.as_str().into(), pool: request.pool, intervals: request.intervals,
            root_set_version: self.roots.version(), next_source: 0, keeper_streams,
            head_shards: heads.into_iter().map(|(shard, sequence)| proto::HeadFeedCursor { shard, sequence, through: sequence }).collect(),
        })
    }

    async fn admit(
        &self, node: &NodeHeads, grant: &VerifiedWorkloadGrant, pool: &str, ranges: &[FeedInterval], target: Target<'_>,
    ) -> Reply<CapabilityAdmission> {
        if pool != self.pool.as_str() {
            return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "pool watch on another pool".into() }));
        }
        grant.admit_feed(node.cell.as_str(), self.pool.as_str(), ranges, (&self.clock).now())
            .map_err(|_| Reason::Forbidden(Empty {}))?;
        grant.admit_capability(node, self.pool.as_str(), target, &self.clock).await.map_err(|error| refusal(&error))
    }

    async fn keepers(&self, node: &NodeHeads) -> Reply<BTreeSet<u128>> {
        let now = u64::try_from((&self.clock).now().0 / 1000).unwrap_or_default();
        Ok(node.logs.watch_keepers(now).await.map_err(|error| refusal(&error))?
            .into_iter().map(|keeper| keeper.0).collect())
    }

    pub(super) async fn poll(&self, node: &NodeHeads, principal: &Principal, request: proto::PoolWatchRequest) -> Reply<proto::PoolWatchPage> {
        if request.wait_millis == 0 {
            return self.poll_interval(node, principal, request, None).await;
        }
        let grant = principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
        let ranges: Vec<_> = request.intervals.iter().map(interval).collect();
        let capability = self.admit(node, grant, &request.pool, &ranges, Target::Feed(&ranges)).await?;
        let feed = node.logs.pool_head_feed(&self.pool).ok_or(Reason::Unavailable(Empty {}))?;
        let page = wait_for_page(feed.change_signal(), request.wait_millis, request.position.clone(), |position| {
            let request = proto::PoolWatchRequest { position, ..request.clone() };
            self.poll_interval(node, principal, request, None)
        }).await?;
        let now = (&self.clock).now();
        grant.admit_feed(node.cell.as_str(), self.pool.as_str(), &ranges, now).map_err(|error| refusal(&error))?;
        capability.check(now).map_err(|error| refusal(&error))?;
        Ok(page)
    }

    async fn poll_interval(
        &self, node: &NodeHeads, principal: &Principal, request: proto::PoolWatchRequest, database: Option<Db>,
    ) -> Reply<proto::PoolWatchPage> {
        let grant = principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
        let ranges: Vec<_> = request.intervals.iter().map(interval).collect();
        let target = database.map_or(Target::Feed(&ranges), |db| Target::Database(*db.0.as_bytes(), &ranges[0].start));
        let capability = self.admit(node, grant, &request.pool, &ranges, target).await?;
        let log = PoolWatchLog::open(node.logs.as_ref(), &self.pool).map_err(|error| refusal(&error))?
            .ok_or(Reason::Unavailable(Empty {}))?;
        let prior = match request.position {
            Some(prior) => {
                if prior.cell != node.cell.as_str() || prior.pool != self.pool.as_str()
                    || !ranges.iter().all(|range| prior.intervals.iter().any(|existing| interval(existing).covers(range)))
                {
                    return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "pool watch cursor does not cover the requested scope and intervals".into() }));
                }
                prior
            }
            None => proto::PoolWatchPosition::default(),
        };
        let mut states: BTreeMap<_, _> = request.databases.into_iter().map(|cursor| (cursor.database_id.clone(), cursor)).collect();
        let selection = database.map(|db| {
            let state = states.get(db.0.as_bytes().as_slice());
            (db, state)
        });
        let mut sources = self.sources(node, &log, &ranges, &prior, selection).await?;
        let mut changes = BTreeMap::new();
        let mut traversed = 0;
        let mut offset = (prior.next_source as usize).checked_rem(sources.len()).unwrap_or_default();
        loop {
            let mut progressed = false;
            for step in 0..sources.len() {
                let index = (offset + step) % sources.len();
                let source = &mut sources[index];
                let Some(entry) = source.entries.front() else { continue };
                let result = if database.is_some_and(|db| db.0 != rtdb_types::log_address::database(entry.address())) {
                    true
                } else {
                    self.apply(node, &log, grant, &capability, &ranges, entry, &mut states, &mut changes).await?
                };
                if result {
                    source.advance(entry.sequence());
                    progressed = true;
                    traversed += 1;
                    if traversed == PAGE_LIMIT {
                        offset = (index + 1) % sources.len();
                        break;
                    }
                }
            }
            if !progressed || traversed == PAGE_LIMIT { break; }
        }
        if traversed == 0 && sources.iter().any(|source| !source.entries.is_empty()) {
            return Err(Reason::IncompleteHistory(Empty {}));
        }
        let mut position = proto::PoolWatchPosition {
            cell: node.cell.as_str().into(), pool: self.pool.as_str().into(),
            intervals: request.intervals, next_source: offset as u32, ..Default::default()
        };
        for source in sources { source.append_position(&mut position); }
        capability.check((&self.clock).now()).map_err(|error| refusal(&error))?;
        let version = self.roots.version();
        let pool_lifecycle = (database.is_none() && version > prior.root_set_version).then(|| proto::PoolWatchLifecycle {
            kind: ChangeKind::RootsRotated as i32, head: None,
            detail: Some(proto::pool_watch_lifecycle::Detail::RootsRotated(proto::PoolRootsRotated {
                pool: self.pool.to_string(), root_set_version: version,
            })),
        }).into_iter().collect();
        position.root_set_version = version;
        Ok(proto::PoolWatchPage { changes: changes.into_values().collect(), position: Some(position), pool_lifecycle })
    }

    async fn sources(
        &self, node: &NodeHeads, log: &PoolWatchLog, ranges: &[FeedInterval], prior: &proto::PoolWatchPosition,
        selection: Option<(Db, Option<&proto::PoolWatchDatabaseCursor>)>,
    ) -> Reply<Vec<Source>> {
        let cursors = prior.head_shards.iter().map(|cursor| (cursor.shard.clone(), cursor.sequence)).collect();
        let heads = log.heads(ranges, &cursors, PER_SOURCE).await.map_err(head_feed_refusal)?;
        let keepers: BTreeSet<_> = if let Some((db, cursor)) = selection {
            let mut keepers = BTreeSet::new();
            let address = rtdb_types::log_address::db_ref(log.scope(), db.0);
            if let Some(cursor) = cursor && let Some(Head::Hot { genesis, .. }) = cursor_head(log, &address, cursor)? {
                keepers.extend(genesis.members.iter().map(|member| member.keeper.0));
            }
            for change in heads.iter().flat_map(|page| &page.entries).filter(|change| change.db == address) {
                if let Some(observed) = &change.head && let Head::Hot { genesis, .. } = &observed.head.value {
                    if !log.verify_head(&address, observed) { return Err(incomplete()); }
                    keepers.extend(genesis.members.iter().map(|member| member.keeper.0));
                }
            }
            keepers
        } else {
            let keepers = self.keepers(node).await?;
            if prior.keeper_streams.iter().any(|cursor| u128_of(&cursor.keeper_id).is_none_or(|id| !keepers.contains(&id))) {
                return Err(expired());
            }
            keepers
        };
        let mut sources: Vec<_> = heads.into_iter().map(|page| Source {
            position: Position::Head(proto::HeadFeedCursor { shard: page.shard, sequence: page.after, through: page.through }),
            entries: page.entries.into_iter().map(Entry::Head).collect(),
        }).collect();

        let pages = stream::iter(keepers)
            .map(|keeper| async move {
                let id = Bytes::copy_from_slice(&keeper.to_be_bytes());
                let intervals: Vec<_> = ranges.iter().map(|range| {
                    let cursor = prior.keeper_streams.iter().filter(|cursor| cursor.keeper_id == id).filter_map(|cursor| {
                        let covered = interval(cursor.interval.as_ref()?);
                        (covered.covers(range)).then_some((covered, KeeperWatchCursor {
                            generation: u128_of(&cursor.generation)?,
                            sequence: cursor.sequence,
                        }))
                    }).max_by_key(|(_, cursor)| cursor.sequence);
                    KeeperWatchInterval { range: range.clone(), cursor }
                }).collect();
                let pages = node.logs.watch_advances(log.scope(), PoolKeeperId(keeper), &intervals, PER_SOURCE)
                    .await.map_err(|error| match error {
                        KeeperWatchError::Retired => expired(),
                        KeeperWatchError::Refused(error) => refusal(&log_error(error)),
                    })?;
                if pages.len() != intervals.len() { return Err(incomplete()); }
                Ok(pages.into_iter().zip(intervals).map(|(page, interval)| {
                    let held = interval.cursor.as_ref().map(|(_, cursor)| keeper_cursor(&id, &interval.range, cursor));
                    let complete = keeper_cursor(&id, &interval.range, &page.next);
                    Source {
                        position: Position::Keeper { held, complete },
                        entries: page.entries.into_iter().map(Entry::Seal).collect(),
                    }
                }).collect::<Vec<_>>())
            }).buffered(IN_FLIGHT).collect::<Vec<Reply<Vec<Source>>>>().await;
        for page in pages { sources.extend(page?); }
        Ok(sources)
    }

    async fn apply(
        &self, node: &NodeHeads, log: &PoolWatchLog, grant: &VerifiedWorkloadGrant, capability: &CapabilityAdmission,
        ranges: &[FeedInterval], entry: &Entry,
        states: &mut BTreeMap<Bytes, proto::PoolWatchDatabaseCursor>, changes: &mut BTreeMap<Bytes, proto::PoolWatchChange>,
    ) -> Reply<bool> {
        if !ranges.iter().any(|range| range.contains(entry.key())) { return Ok(true); }
        let now = (&self.clock).now();
        grant.admit_feed_change(entry.key(), now).map_err(|_| Reason::Forbidden(Empty {}))?;
        capability.check(now).map_err(|error| refusal(&error))?;
        let id = Bytes::copy_from_slice(&entry.address().db.0.to_be_bytes());
        let state = states.entry(id.clone()).or_insert_with(|| proto::PoolWatchDatabaseCursor { database_id: id.clone(), ..Default::default() });
        let mut life = None;
        let mut scope = state.head.as_ref().and_then(|head| head.scope.clone());
        match entry {
            Entry::Head(change) => {
                let (mut event, latest) = self.lifecycle(log, change, &id)?;
                if let Some(proto::pool_watch_lifecycle::Detail::Due(due)) = &mut event.detail {
                    let certificate = grant.client_certificate().ok_or(Reason::Forbidden(Empty {}))?;
                    let chain = self.roots.issue_due(node.cell.as_str(), self.pool.as_str(), change.db.db.0.to_be_bytes(), certificate, now)
                        .await.map_err(|error| refusal(&error))?;
                    due.ticket = serde_json::to_vec(&chain).map_err(|_| incomplete())?.into();
                }
                if let Some(head) = latest {
                    if !links_head(log, &change.db, state, change, &head)? { return Ok(false); }
                    scope = head.scope.clone();
                    if state.committed.as_ref().is_none_or(|prior| head.cut.as_ref().is_some_and(|cut| cut.position >= prior.position))
                        || change.kind == ChangeKind::Lost
                    {
                        state.committed = head.cut.clone().map(|mut cut| {
                            if let Some(previous) = state.committed.as_ref().filter(|previous| previous.position == cut.position) {
                                cut.time_micros = cut.time_micros.or(previous.time_micros);
                            }
                            cut
                        });
                    }
                    if change.kind == ChangeKind::Lost { state.last = None; }
                    state.head = Some(head);
                }
                if let Some(detail) = &event.detail {
                    use proto::pool_watch_lifecycle::Detail;
                    let (placed, cut) = match detail {
                        Detail::Suspension(receipt) => (receipt.scope.clone(), receipt.fence_cut.as_ref()),
                        Detail::Resumption(receipt) => (receipt.successor.clone(), receipt.resumed_cut.as_ref()),
                        Detail::Restored(_) | Detail::Due(_) | Detail::RootsRotated(_) => (None, None),
                    };
                    scope = match detail { Detail::Resumption(_) => placed.or(scope), _ => scope.or(placed) };
                    if let Some(cut) = cut.filter(|cut| state.committed.as_ref().is_none_or(|before| cut.position >= before.position)) {
                        state.committed = Some(cut.clone());
                    }
                }
                if scope.is_none() && change.kind == ChangeKind::Due {
                    let observed = log.current_head(&change.db).await.map_err(|error| refusal(&error))?;
                    if !log.verify_head(&change.db, &observed) { return Err(incomplete()); }
                    let head = wire_head(&observed, &change.db, &id)?;
                    scope = head.scope.clone();
                    state.committed = head.cut.clone();
                    state.head = Some(head);
                }
                life = Some(event);
            }
            Entry::Seal(change) => {
                match seal_step(log, state, change)? {
                    SealStep::Wait => return Ok(false),
                    SealStep::Duplicate => return Ok(true),
                    SealStep::Advance => {}
                }
                let seal = &change.seal;
                let genesis = &change.genesis;
                let committed = seal.commit.min(seal.last);
                if committed >= genesis.base && state.committed.as_ref().is_none_or(|cut| cut.position < committed.0) {
                    let before = state.committed.as_ref();
                    let time_micros = match log.time_at(genesis, Lsn(before.map_or(0, |cut| cut.position)), committed)
                        .await.map_err(|error| refusal(&error))?
                    {
                        WatchTime::Batch(time) => Some(time),
                        WatchTime::NoBatch => before.and_then(|cut| cut.time_micros),
                        WatchTime::Missing => None,
                    };
                    state.committed = Some(proto::Cut { database_id: id.clone(), position: committed.0, time_micros });
                }
                state.last = Some(seal_evidence(genesis, Some(seal), proto::SealKind::Covering));
            }
        }
        let output = changes.entry(id.clone()).or_insert_with(|| proto::PoolWatchChange {
            database_id: id,
            feed_key: entry.key().clone(),
            ..Default::default()
        });
        output.scope = scope.or_else(|| output.scope.clone());
        output.committed = state.committed.clone();
        output.cursor = Some(state.clone());
        output.lifecycle.extend(life);
        Ok(true)
    }

    fn lifecycle(&self, log: &PoolWatchLog, change: &HeadChange, id: &Bytes) -> Reply<(proto::PoolWatchLifecycle, Option<proto::PoolWatchHead>)> {
        use proto::pool_watch_lifecycle::Detail;
        let mut head = change.head.as_ref().map(|observed| {
            if !log.verify_head(&change.db, observed) || matches!(&observed.head.value, Head::Hot { genesis, .. } if genesis.feed_key.as_bytes() != change.feed_key.as_ref()) {
                return Err(incomplete());
            }
            wire_head(observed, &change.db, id)
        }).transpose()?;
        let db = Db(rtdb_types::log_address::database(&change.db));
        let cell = Cell::new(change.db.cell.as_str());
        let detail = match change.kind {
            ChangeKind::Restored => {
                let restored = log.restore_seal(&change.db, change.head.as_ref().ok_or_else(incomplete)?, &change.detail)
                    .map_err(|_| incomplete())?;
                let Some(proto::pool_watch_head::Head::Parked(parked)) = head.as_mut().and_then(|head| head.head.as_mut()) else {
                    return Err(incomplete());
                };
                parked.evidence = Some(proto::parked_head::Evidence::Exact(seal_evidence(
                    &restored.genesis, restored.seal.as_ref(), proto::SealKind::Exact,
                )));
                Some(Detail::Restored(change.detail.clone()))
            }
            ChangeKind::Suspended | ChangeKind::Resumed => {
                let observed = SuspensionRegisters::decode_feed_change(&change.detail).map_err(|error| refusal(&error))?;
                Some(match observed {
                    SuspensionRecord::Suspended { suspension, .. }
                        if change.kind == ChangeKind::Suspended && suspension.scope.database_id == db =>
                    {
                        let mut receipt = crate::lifecycle_api::suspension_receipt(&suspension, &self.pool, &cell).map_err(|error| refusal(&error))?;
                        receipt.retry_key = Bytes::new();
                        verify_suspension_seal(receipt.sealed.as_ref(), receipt.fence_cut.as_ref(), &change.db)?;
                        Detail::Suspension(receipt)
                    }
                    SuspensionRecord::Resumed { resume, successor_epoch, .. }
                        if change.kind == ChangeKind::Resumed && resume.suspension.scope.database_id == db =>
                    {
                        let mut receipt = crate::lifecycle_api::resumption_receipt(&resume, successor_epoch, &self.pool, &cell).map_err(|error| refusal(&error))?;
                        receipt.retry_key = Bytes::new();
                        if let Some(suspension) = &mut receipt.suspension { suspension.retry_key = Bytes::new(); }
                        verify_suspension_seal(receipt.sealed.as_ref(), receipt.resumed_cut.as_ref(), &change.db)?;
                        Detail::Resumption(receipt)
                    }
                    _ => return Err(incomplete()),
                })
            }
            ChangeKind::Due => {
                let due = DeadlineDue::decode(&change.detail).ok_or_else(incomplete)?;
                Some(Detail::Due(proto::Due {
                    slot: due.slot, at_millis: due.at, event_id: Bytes::copy_from_slice(due.token.as_bytes()),
                    range_shard: change.shard.clone(), sequence: change.sequence, ticket: Bytes::new(),
                }))
            }
            _ if head.is_some() => None,
            _ => return Err(incomplete()),
        };
        let event = proto::PoolWatchLifecycle { kind: change.kind as i32, head: head.clone(), detail };
        Ok((event, head))
    }
}

async fn wait_for_page<Fut>(
    signal: &Notify, wait_millis: u32, mut position: Option<proto::PoolWatchPosition>,
    mut read: impl FnMut(Option<proto::PoolWatchPosition>) -> Fut,
) -> Reply<proto::PoolWatchPage>
where
    Fut: Future<Output = Reply<proto::PoolWatchPage>>,
{
    let cap = tokio::time::sleep(Duration::from_millis(u64::from(wait_millis.min(MAX_WAIT_MILLIS))));
    tokio::pin!(cap);
    let mut latest = None;
    loop {
        let notified = signal.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let page = tokio::select! {
            biased;
            _ = &mut cap => return latest.ok_or(Reason::Unavailable(Empty {})),
            page = read(position.take()) => page?,
        };
        if !page.changes.is_empty() || !page.pool_lifecycle.is_empty() {
            return Ok(page);
        }
        position = page.position.clone();
        latest = Some(page);
        tokio::select! {
            biased;
            _ = &mut cap => return latest.ok_or(Reason::Unavailable(Empty {})),
            _ = &mut notified => {}
            _ = tokio::time::sleep(REMOTE_RECHECK) => {}
        }
    }
}

pub(super) fn wire_head(observed: &HeadObservation, db: &DbRef, id: &Bytes) -> Reply<proto::PoolWatchHead> {
    use proto::{pool_watch_head::Head as WireHead, pool_watch_ended::{Cause, Destination, Loss, Split, Terminal, split}};
    let genesis_only = |genesis| seal_evidence(genesis, None, proto::SealKind::Covering);
    let at = observed.head.value.recorded().0;
    let head = match &observed.head.value {
        Head::Hot { genesis, .. } => WireHead::Awake(proto::AwakeHead { sealed: Some(genesis_only(genesis)) }),
        Head::Cold { root, through, chain, basis, last_masking } => {
            let evidence = basis.checkpoint().filter(|checkpoint| checkpoint.through == *through && checkpoint.chain == *chain)
                .and_then(|checkpoint| match &checkpoint.evidence {
                    CheckpointEvidence::Sealed { .. } => Some(proto::parked_head::Evidence::FenceBacked(proto::FenceBacked {
                        writer_epoch: observed.writer_epoch, checkpoint: checkpoint.bytes().into(),
                    })),
                    CheckpointEvidence::Committed { .. } => None,
                });
            WireHead::Parked(proto::ParkedHead {
                through: at, chain: Bytes::copy_from_slice(chain), root: root.clone(),
                basis: basis_bytes(basis), last_masking: last_masking.0, evidence,
            })
        }
        Head::End { root, chain, basis, cause, last_masking, .. } => {
            let destination = |(pool, id): &(logkeeper_contract::PoolId, logkeeper_contract::DbId)| Destination {
                pool: pool.as_str().into(), database_id: Bytes::copy_from_slice(&id.0.to_be_bytes()),
            };
            let cause = match cause {
                EndCause::Moved { to } => Cause::Moved(destination(to)),
                EndCause::Lost { successor } => Cause::Lost(Loss { successor: successor.as_ref().map(destination) }),
                EndCause::Terminal { last, .. } => Cause::Terminal(Terminal { last_segment: last.as_deref().map(genesis_only) }),
                EndCause::Split { successors } => Cause::Split(Split {
                    successors: successors.iter().map(|(db, bytes)| {
                        let filter = rtdb_types::lineage::ForkFilter::from_split_bytes(bytes).map_err(|_| incomplete())?;
                        Ok(split::Successor {
                            pool: db.pool.as_str().into(),
                            child: Some(proto::SplitChild {
                                database_id: Bytes::copy_from_slice(&db.db.0.to_be_bytes()),
                                filter: Some(proto::split_child::Filter::from(&filter)),
                            }),
                        })
                    }).collect::<Reply<_>>()?,
                }),
            };
            WireHead::Ended(proto::PoolWatchEnded {
                root: root.clone(), chain: Bytes::copy_from_slice(chain), basis: basis_bytes(basis), last_masking: last_masking.0, cause: Some(cause),
            })
        }
    };
    Ok(proto::PoolWatchHead {
        version: observed.head.version.0, head: Some(head),
        scope: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: id.clone(), writer_epoch: observed.writer_epoch }, db.pool.as_str(), db.cell.as_str(),
        )),
        cut: Some(proto::Cut { database_id: id.clone(), position: at, time_micros: observed.cut.time_micros }),
        frame_digest: observed.cut.frame_digest.map(|digest| Bytes::copy_from_slice(&digest)),
    })
}

fn links_head(log: &PoolWatchLog, db: &DbRef, state: &proto::PoolWatchDatabaseCursor, change: &HeadChange, head: &proto::PoolWatchHead) -> Reply<bool> {
    if state.head.as_ref().is_some_and(|before| head.version <= before.version) { return Err(incomplete()); }
    let Some(observed) = &change.head else { return Err(incomplete()) };
    let next = &observed.head.value;
    let previous = cursor_head(log, db, state)?;
    let last = last_seal(log, db, state)?;
    if change.kind == ChangeKind::Lost { return Ok(true); }
    if let Some(Head::Cold { root, through, chain, basis, last_masking }) = &previous
        && let Head::End { end, root: ended_root, chain: ended_chain, basis: ended_basis, last_masking: ended_masking,
            cause: EndCause::Split { .. } } = next
        && (end != through || ended_root.as_ref() != Some(root) || ended_chain != chain
            || ended_basis != basis || ended_masking != last_masking)
    {
        return Err(incomplete());
    }
    if let Some(Head::Cold { root, through, chain, basis, .. }) = &previous
        && let Head::Hot { genesis, .. } = next
    {
        let linked = match &genesis.predecessor {
            Predecessor::Empty => matches!(basis, RootBasis::Empty),
            Predecessor::Checkpoint(checkpoint) => basis.checkpoint() == Some(checkpoint.as_ref()),
            Predecessor::Root { digest, through: cut, chain: digest_chain, basis: previous_basis } =>
                *digest == root_digest(root) && cut == through && digest_chain == chain && previous_basis == basis,
            Predecessor::Segment { .. } => false,
        };
        if !linked { return Err(incomplete()); }
    }
    if let Some(Head::Hot { genesis: previous, .. }) = &previous {
        let point = match next {
            Head::Hot { genesis, .. } => {
                let continuation = continues(previous, genesis).map_err(|_| incomplete())?;
                Some((continuation.last, continuation.chain))
            }
            Head::Cold { .. } | Head::End { .. } => next.checkpoint()
                .filter(|cp| cp.genesis().id() == previous.id()).map(|cp| (cp.through, cp.chain)),
        };
        if let Some((through, chain)) = point {
            let before = last.as_ref().filter(|(genesis, _)| genesis.id() == previous.id())
                .map_or((previous.predecessor_end(), chain_base(previous.id())), |(_, seal)| (seal.last, seal.chain));
            if before.0 < through { return Ok(false); }
            if before != (through, chain) { return Err(incomplete()); }
        }
    }
    if let Some((_, seal)) = last {
        if next.recorded() < seal.commit.min(seal.last) { return Err(incomplete()); }
    }
    Ok(true)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SealStep { Wait, Duplicate, Advance }

pub(super) fn seal_step(log: &PoolWatchLog, state: &proto::PoolWatchDatabaseCursor, entry: &KeeperWatchEntry) -> Reply<SealStep> {
    let genesis = &entry.genesis;
    let seal = &entry.seal;
    let prior = last_seal(log, &genesis.db, state)?;
    if entry.feed_key.as_ref() != genesis.feed_key.as_bytes() || !log.verify_genesis(genesis) || verify(genesis, seal).is_err() {
        return Err(incomplete());
    }
    let current = cursor_head(log, &genesis.db, state)?;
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
        return Err(incomplete());
    }
    if seal.previous_last == genesis.predecessor_end() && seal.previous == chain_base(genesis.id()) {
        Ok(SealStep::Advance)
    } else {
        Ok(SealStep::Wait)
    }
}

fn cursor_head(log: &PoolWatchLog, db: &DbRef, state: &proto::PoolWatchDatabaseCursor) -> Reply<Option<Head>> {
    use proto::{pool_watch_ended::Cause, pool_watch_head::Head as WireHead};
    let Some(last) = &state.head else { return Ok(None) };
    let scope = last.scope.as_ref().ok_or_else(incomplete)?;
    let coordinates = scope.r#ref.as_ref().ok_or_else(incomplete)?;
    let cut = last.cut.as_ref().ok_or_else(incomplete)?;
    let id = db.db.0.to_be_bytes();
    if scope.cell != db.cell.as_str() || scope.pool != db.pool.as_str()
        || coordinates.database_id.as_ref() != id || cut.database_id.as_ref() != id
        || coordinates.writer_epoch == 0 || coordinates.writer_epoch > last.version
    {
        return Err(incomplete());
    }
    let at = Lsn(cut.position);
    let inline_genesis = |evidence: &proto::SealEvidence| {
        let (genesis, seal) = decode(evidence, None).map_err(|_| incomplete())?;
        if seal.is_some() || &genesis.db != db || !log.verify_genesis(&genesis) { return Err(incomplete()); }
        Ok(genesis)
    };
    let value = match last.head.as_ref().ok_or_else(incomplete)? {
        WireHead::Awake(awake) => Head::hot(inline_genesis(awake.sealed.as_ref().ok_or_else(incomplete)?)?),
        WireHead::Parked(parked) if parked.through == at.0 => Head::Cold {
            root: parked.root.clone(), through: at, chain: parked.chain.as_ref().try_into().map_err(|_| incomplete())?,
            basis: RootBasis::decode(&parked.basis).ok_or_else(incomplete)?, last_masking: Lsn(parked.last_masking),
        },
        WireHead::Ended(ended) => {
            let destination = |dest: &proto::pool_watch_ended::Destination| -> Reply<(PoolId, DbId)> {
                let pool = PoolId::new(dest.pool.as_str()).ok_or_else(incomplete)?;
                let id = u128_of(&dest.database_id).map(DbId).ok_or_else(incomplete)?;
                Ok((pool, id))
            };
            let cause = match ended.cause.as_ref().ok_or_else(incomplete)? {
                Cause::Moved(to) => EndCause::Moved { to: destination(to)? },
                Cause::Lost(loss) => EndCause::Lost { successor: loss.successor.as_ref().map(destination).transpose()? },
                Cause::Terminal(terminal) => EndCause::Terminal {
                    last: terminal.last_segment.as_ref().map(inline_genesis).transpose()?.map(Box::new), memo: Bytes::new(),
                },
                Cause::Split(split) => {
                    let successors: Vec<(DbRef, Bytes)> = split.successors.iter().map(|successor| {
                        let child = successor.child.as_ref().ok_or_else(incomplete)?;
                        let id = u128_of(&child.database_id).map(DbId).ok_or_else(incomplete)?;
                        let pool = PoolId::new(&successor.pool).ok_or_else(incomplete)?;
                        let filter = child.filter.as_ref().map(rtdb_types::lineage::ForkFilter::from).ok_or_else(incomplete)?;
                        let filter = filter.split_bytes().map_err(|_| incomplete())?;
                        Ok((DbRef { cell: db.cell.clone(), pool, db: id }, filter.into()))
                    }).collect::<Reply<Vec<_>>>()?;
                    if !(1..=logkeeper_contract::MAX_SPLIT_SUCCESSORS).contains(&successors.len())
                        || successors.iter().any(|(successor, filter)| successor.same_database(db)
                            || filter.len() > logkeeper_contract::MAX_SPLIT_FILTER_BYTES)
                        || successors.iter().map(|(successor, _)| successor.db.0).collect::<std::collections::BTreeSet<_>>().len() != successors.len()
                    {
                        return Err(incomplete());
                    }
                    EndCause::Split { successors }
                }
            };
            Head::End {
                end: at, chain: ended.chain.as_ref().try_into().map_err(|_| incomplete())?,
                root: ended.root.clone(), cause, basis: RootBasis::decode(&ended.basis).ok_or_else(incomplete)?,
                last_masking: Lsn(ended.last_masking),
            }
        }
        _ => return Err(incomplete()),
    };
    let head = HeadObservation {
        head: Versioned { value, version: HeadVersion(last.version) },
        writer_epoch: coordinates.writer_epoch, cut: Default::default(),
    };
    if head.head.value.recorded() != at || !log.verify_head(db, &head) { return Err(incomplete()); }
    Ok(Some(head.head.value))
}

fn last_seal(log: &PoolWatchLog, db: &DbRef, state: &proto::PoolWatchDatabaseCursor) -> Reply<Option<(SegmentGenesis, BatchSeal)>> {
    state.last.as_ref().map(|evidence| {
        let (genesis, seal) = decode(evidence, None).map_err(|_| incomplete())?;
        let seal = seal.ok_or_else(incomplete)?;
        if &genesis.db != db || !log.verify_genesis(&genesis) || verify(&genesis, &seal).is_err() { return Err(incomplete()); }
        Ok((genesis, seal))
    }).transpose()
}

fn verify_suspension_seal(evidence: Option<&proto::SealEvidence>, cut: Option<&proto::Cut>, db: &DbRef) -> Reply<()> {
    let cut = cut.ok_or_else(incomplete)?;
    if cut.position == 0 { return Ok(()); }
    let (genesis, seal) = decode(evidence.ok_or_else(incomplete)?, None).map_err(|_| incomplete())?;
    let seal = seal.ok_or_else(incomplete)?;
    if &genesis.db != db || !seal.holds(Lsn(cut.position)) || verify(&genesis, &seal).is_err() {
        return Err(incomplete());
    }
    Ok(())
}

fn interval(range: &proto::FeedKeyInterval) -> FeedInterval {
    FeedInterval { start: range.start.to_vec(), end: range.end.as_ref().map(|end| end.to_vec()) }
}

fn keeper_cursor(id: &Bytes, range: &FeedInterval, cursor: &KeeperWatchCursor) -> proto::KeeperFeedCursor {
    proto::KeeperFeedCursor {
        keeper_id: id.clone(), generation: Bytes::copy_from_slice(&cursor.generation.to_be_bytes()), sequence: cursor.sequence,
        interval: Some(proto::FeedKeyInterval { start: range.start.clone().into(), end: range.end.clone().map(Into::into) }),
    }
}

fn u128_of(bytes: &[u8]) -> Option<u128> {
    Some(u128::from_be_bytes(bytes.try_into().ok()?))
}

fn incomplete() -> Reason { Reason::IncompleteHistory(Empty {}) }
fn head_feed_refusal(error: HeadFeedError) -> Reason {
    match error {
        HeadFeedError::Retired => expired(),
        HeadFeedError::Refused(error) => refusal(&log_error(error)),
    }
}

fn expired() -> Reason { Reason::CursorExpired(proto::refusal::CursorExpired::default()) }

mod subscription;

#[cfg(test)]
mod wait_tests {
    use std::{cell::Cell, future::ready};

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_held_pool_watch_returns_on_a_due_signal_and_keeps_its_progress() {
        let signal = Notify::new();
        let due = Cell::new(false);
        let cursor = proto::PoolWatchPosition { root_set_version: 12, ..Default::default() };
        let request = wait_for_page(&signal, MAX_WAIT_MILLIS, None, |prior| {
            let changes = if due.get() {
                assert_eq!(prior.as_ref(), Some(&cursor));
                vec![proto::PoolWatchChange {
                    lifecycle: vec![proto::PoolWatchLifecycle {
                        kind: ChangeKind::Due as i32,
                        detail: Some(proto::pool_watch_lifecycle::Detail::Due(proto::Due::default())),
                        ..Default::default()
                    }],
                    ..Default::default()
                }]
            } else {
                Vec::new()
            };
            ready(Ok(proto::PoolWatchPage { changes, position: Some(cursor.clone()), pool_lifecycle: Vec::new() }))
        });
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        due.set(true);
        signal.notify_waiters();
        let page = match futures::poll!(&mut request) {
            std::task::Poll::Ready(page) => page.unwrap(),
            std::task::Poll::Pending => panic!("a due signal wakes the watch without waiting for the remote recheck"),
        };
        assert_eq!(page.changes[0].lifecycle[0].kind, ChangeKind::Due as i32);
        assert_eq!(page.position, Some(cursor));
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_pool_watch_returns_its_empty_position_at_the_thirty_second_cap() {
        let signal = Notify::new();
        let expected = proto::PoolWatchPosition { root_set_version: 14, ..Default::default() };
        let request = wait_for_page(&signal, u32::MAX, None, |_| {
            ready(Ok(proto::PoolWatchPage { position: Some(expected.clone()), ..Default::default() }))
        });
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        tokio::time::advance(Duration::from_millis(29_999)).await;
        assert!(futures::poll!(&mut request).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(request.await.unwrap().position, Some(expected));
    }
}

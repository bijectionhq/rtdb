use std::collections::{BTreeMap, BTreeSet, HashMap};

use logkeeper_contract::{
    AdvanceStream, BatchSeal, CheckpointEvidence, FeedKey, FeedKeyRange, KeeperId, OwnerCursor, Scope, DbId, DbRef, EndCause, Head, HeadVersion, Lsn, PoolId, Predecessor, RootBasis, SegmentGenesis,
    Versioned,
};
use prost::Message;

use crate::protocol::seal_evidence::decode;
use rtdb_budget::memory::MemoryReservation;
use rtdb_cell::pool_watch::{ChangeKind, DeadlineDue, HeadChange, HeadObservation, HeadFeedError, KeeperWatchEntry, PoolWatchLog, SealStep, WatchTime, page::{self, Applied, Drain, Entry, PageSource, Position}};
use rtdb_auth::{CapabilityAdmission, Clock, VerifiedWorkloadGrant, grant_follower::RootFollower};
use rtdb_cell::grant_roots::GrantSource;
use rtdb_cell::head_access::{SuspensionChange, suspension_change};
use {rtdb_identity::capability::Target, rtdb_log::feed_key::FeedInterval};

use rtdb_log::writer_seal::{VerifiedSeal, WriterSeal};

use super::*;

const PER_SOURCE: usize = 64;
const CHANGE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct PageChanges {
    bytes: usize,
    consumed_bytes: usize,
    by_database: BTreeMap<Bytes, EncodedChange>,
}

struct EncodedChange {
    value: proto::PoolWatchChange,
    lifecycle_bytes: usize,
    field_bytes: usize,
}

struct HeldCursor {
    cursor: proto::PoolWatchDatabaseCursor,
    _memory: Option<Arc<MemoryReservation>>,
}

type DatabaseCursors = HashMap<Bytes, HeldCursor>;

fn database_cursors(cursors: Vec<proto::PoolWatchDatabaseCursor>) -> DatabaseCursors {
    cursors.into_iter().map(|cursor| {
        (cursor.database_id.clone(), HeldCursor { cursor, _memory: None })
    }).collect()
}

impl PageChanges {
    fn cursor<'a>(&'a self, prior: &'a DatabaseCursors, id: &[u8]) -> Option<&'a proto::PoolWatchDatabaseCursor> {
        self.by_database.get(id).and_then(|change| change.value.cursor.as_ref())
            .or_else(|| prior.get(id).map(|held| &held.cursor))
    }

    fn push(&mut self, mut value: proto::PoolWatchChange, limit: usize) -> Reply<Applied> {
        let previous = self.by_database.get(&value.database_id);
        let lifecycle_bytes = value.encoded_len();
        let new_lifecycle = std::mem::take(&mut value.lifecycle);
        let lifecycle_bytes = lifecycle_bytes - value.encoded_len();
        value.scope = value.scope.or_else(|| previous.and_then(|change| change.value.scope.clone()));
        let lifecycle_bytes = lifecycle_bytes + previous.map_or(0, |change| change.lifecycle_bytes);
        let len = value.encoded_len() + lifecycle_bytes;
        let field_bytes = 1 + prost::length_delimiter_len(len) + len;
        let bytes = self.bytes - previous.map_or(0, |change| change.field_bytes) + field_bytes;
        if bytes > limit {
            if self.by_database.is_empty() {
                return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "pool watch change exceeds the page byte budget".into() }));
            }
            return Ok(Applied::PageFull);
        }
        let id = value.database_id.clone();
        if let Some(previous) = self.by_database.remove(&id) {
            value.lifecycle = previous.value.lifecycle;
        }
        value.lifecycle.extend(new_lifecycle);
        self.by_database.insert(id, EncodedChange { value, lifecycle_bytes, field_bytes });
        self.bytes = bytes;
        Ok(Applied::Consumed)
    }
}

struct ReadPage {
    page: proto::PoolWatchPage,
    full: bool,
}

pub(super) struct PoolWatch {
    pub(super) pool: String,
    pub(super) clock: &'static dyn rtdb_budget::runtime::HostClock,
    pub(super) roots: RootFollower<GrantSource>,
}

impl NodeHeads {
    pub fn attach_pool_watch(
        &self, pool: String, clock: &'static dyn rtdb_budget::runtime::HostClock,
        source: GrantSource,
    ) {
        let roots = RootFollower::new(clock, source);
        let _ = self.pool_watch.set(PoolWatch { pool, clock, roots });
    }
}

impl PoolWatch {
    pub(super) async fn sign_row_due(&self, claims: rtdb_identity::capability::RowDueClaims)
        -> Reply<Bytes>
    {
        let ticket = self.roots.issue_row_due(claims, (&self.clock).now()).await.map_err(|error| refusal(&error))?;
        serde_json::to_vec(&ticket).map(Bytes::from).map_err(|_| incomplete())
    }

    pub(super) async fn position(
        &self, node: &NodeHeads, principal: &Principal, request: proto::FeedPositionRequest,
    ) -> Reply<proto::PoolWatchPosition> {
        if !request.row_selections.is_empty() {
            row_feed::parse_selections(&request.row_selections)?;
        }
        let grant = principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
        let (ranges, wire_intervals, database) = self
            .resolve_row_scope(node, principal, &request.intervals, request.database_id.as_deref())
            .await?;
        let target = database.map_or(Target::Feed(&ranges), |db| Target::Database(*db.as_bytes(), &ranges[0].start));
        let capability = self.admit(node, grant, &request.pool, &ranges, target).await?;
        let log = node.access.watch_log(&self.pool).map_err(|error| refusal(&error))?
            .ok_or(Reason::Unavailable(Empty {}))?;
        let position = self
            .sample_row_baseline(node, &log, &ranges, wire_intervals, request.row_selections, request.database_id)
            .await?;
        capability.check((&self.clock).now()).map_err(|error| refusal(&error))?;
        Ok(position)
    }

    async fn admit(
        &self, node: &NodeHeads, grant: &VerifiedWorkloadGrant, pool: &str, ranges: &[FeedInterval], target: Target<'_>,
    ) -> Reply<CapabilityAdmission> {
        if pool != self.pool.as_str() {
            return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "pool watch on another pool".into() }));
        }
        grant.admit_feed(node.access.cell(), self.pool.as_str(), ranges, (&self.clock).now())
            .map_err(|_| Reason::Forbidden(Empty {}))?;
        grant.admit_capability(node, self.pool.as_str(), target, &self.clock).await.map_err(|error| refusal(&error))
    }

    fn membership_time(&self) -> u64 {
        u64::try_from((&self.clock).now().0 / 1000).unwrap_or_default()
    }

    pub(super) async fn poll(&self, node: &NodeHeads, principal: &Principal, mut request: proto::PoolWatchRequest) -> Reply<proto::PoolWatchPage> {
        let cursors = database_cursors(std::mem::take(&mut request.databases));
        self.poll_interval(node, principal, request, None, &cursors).await.map(|read| read.page)
    }

    fn poll_interval<'a>(
        &'a self, node: &'a NodeHeads, principal: &'a Principal, request: proto::PoolWatchRequest,
        database: Option<uuid::Uuid>, cursors: &'a DatabaseCursors,
    ) -> futures::future::BoxFuture<'a, Reply<ReadPage>> {
        Box::pin(async move {
            if !request.row_selections.is_empty() {
                return self.poll_row_feed(node, principal, request).await;
            }
            let grant = principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
            let ranges: Vec<_> = request.intervals.iter().map(interval).collect();
            let target = database.map_or(Target::Feed(&ranges), |db| Target::Database(*db.as_bytes(), &ranges[0].start));
            let capability = self.admit(node, grant, &request.pool, &ranges, target).await?;
            let log = node.access.watch_log(&self.pool).map_err(|error| refusal(&error))?
                .ok_or(Reason::Unavailable(Empty {}))?;
            let mut position = match request.position {
                Some(prior) => {
                    if prior.cell != node.access.cell() || prior.pool != self.pool.as_str()
                        || !ranges.iter().all(|range| prior.intervals.iter().any(|existing| interval(existing).covers(range)))
                    {
                        return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "pool watch cursor does not cover the requested scope and intervals".into() }));
                    }
                    prior
                }
                None => proto::PoolWatchPosition::default(),
            };
            let prior_root_version = position.root_set_version;
            let mut changes = PageChanges::default();
            let mut read_any = false;
            let mut full = false;
            loop {
                let mut sources = self.sources(node, &log, &ranges, &position, database.is_some()).await?;
                let mut context = (self, node, &log, grant, &capability, ranges.as_slice(), database, cursors, &mut changes);
                let drain = page::drain(&mut sources, position.next_source, &mut context, |context, entry| Box::pin(async move {
                    let (watch, node, log, grant, capability, ranges, database, cursors, changes) = context;
                    let bytes = entry.encoded_bytes();
                    if changes.consumed_bytes > 0 && bytes > CHANGE_BYTES.saturating_sub(changes.consumed_bytes) {
                        return Ok(Applied::PageFull);
                    }
                    let applied = if database.is_some_and(|db| db != rtdb_log::log_address::database(entry.address())) {
                        Applied::Consumed
                    } else {
                        watch.apply(node, log, grant, capability, ranges, entry, cursors, changes).await?
                    };
                    if matches!(applied, Applied::Consumed) {
                        changes.consumed_bytes += bytes;
                    }
                    Ok::<_, Reason>(applied)
                })).await?;
                let (offset, refill) = match drain {
                    Some(Drain::Continue(next)) => (next, sources.iter().any(PageSource::needs_refill)),
                    Some(Drain::Full(next)) => {
                        full = true;
                        (next, false)
                    }
                    None if read_any => break,
                    None => return Err(incomplete()),
                };
                read_any = true;
                position.next_source = offset;
                position.head_shards.clear();
                position.keeper_streams.clear();
                for source in sources {
                    match source.position() {
                        Some(Position::Head { shard, sequence, through }) => {
                            position.head_shards.push(proto::HeadFeedCursor { shard, sequence, through, replay_base: None });
                        }
                        Some(Position::Keeper { range, cursor }) => {
                            position.keeper_streams.push(keeper_cursor(&range, &cursor));
                        }
                        None => {}
                    }
                }
                if !refill { break; }
            }
            position.cell = node.access.cell().into();
            position.pool = self.pool.as_str().into();
            position.intervals = request.intervals;
            capability.check((&self.clock).now()).map_err(|error| refusal(&error))?;
            let version = self.roots.version();
            let pool_lifecycle = (database.is_none() && version > prior_root_version).then(|| proto::PoolWatchLifecycle {
                kind: ChangeKind::RootsRotated as i32, head: None, previous_scope: None,
                detail: Some(proto::pool_watch_lifecycle::Detail::RootsRotated(proto::PoolRootsRotated {
                    pool: self.pool.to_string(), root_set_version: version,
                })),
            }).into_iter().collect();
            position.root_set_version = version;
            let changes = changes.by_database.into_values().map(|change| change.value).collect();
            let page = proto::PoolWatchPage {
                changes,
                position: Some(position),
                pool_lifecycle,
                row_changes: Vec::new(),
                snapshot_complete: false,
                snapshot_reset: false,
                row_dues: Vec::new(),
            };
            Ok(ReadPage { page, full })
        })
    }

    async fn sources(
        &self, node: &NodeHeads, log: &PoolWatchLog, ranges: &[FeedInterval], prior: &proto::PoolWatchPosition,
        for_database: bool,
    ) -> Reply<Vec<PageSource>> {
        let cursors = prior.head_shards.iter()
            .filter(|cursor| !for_database || rtdb_log::head_feed::valid_shard(&cursor.shard))
            .map(|cursor| (cursor.shard.clone(), cursor.sequence)).collect();
        let heads = if for_database {
            log.heads_for_key(&ranges[0], &cursors, PER_SOURCE).await
        } else {
            log.heads(ranges, &cursors, PER_SOURCE).await
        }.map_err(head_feed_refusal)?;
        let queries = owner_queries(heads.iter().map(|page| page.shard.as_str()), ranges);
        let sources: Vec<_> = heads.into_iter().map(PageSource::head).collect();
        let Some(watch) = node.access.keeper_watch() else { return Ok(sources) };
        let now = self.membership_time();
        let pages = stream::iter(queries)
            .map(|(shard, range)| async move {
                let stream = AdvanceStream { scope: log.scope().clone(), range: keeper_range(&shard)? };
                let cursor = saved_owner(prior, &stream, &range);
                let page = watch.watch_advances(&stream, cursor.as_ref(), &keeper_range(&range)?, PER_SOURCE, now)
                    .await.map_err(|error| match error {
                        logkeeper_contract::Refusal::CursorExpired { floor } => keeper_expired(&range, &floor),
                        error => refusal(&keeper_refusal(error)),
                    })?;
                Ok::<_, Reason>(PageSource::keeper(range, cursor, page, PER_SOURCE))
            }).buffered(IN_FLIGHT);
        collect_owner_pages(sources, pages).await
    }

    async fn apply(
        &self, node: &NodeHeads, log: &PoolWatchLog, grant: &VerifiedWorkloadGrant, capability: &CapabilityAdmission,
        ranges: &[FeedInterval], entry: &Entry,
        cursors: &DatabaseCursors, changes: &mut PageChanges,
    ) -> Reply<Applied> {
        if !ranges.iter().any(|range| range.contains(entry.key())) { return Ok(Applied::Consumed); }
        let now = (&self.clock).now();
        grant.admit_feed_change(entry.key(), now).map_err(|_| Reason::Forbidden(Empty {}))?;
        capability.check(now).map_err(|error| refusal(&error))?;
        let id = Bytes::copy_from_slice(&entry.address().db.0.to_be_bytes());
        let mut state = changes.cursor(cursors, &id).cloned()
            .unwrap_or_else(|| proto::PoolWatchDatabaseCursor { database_id: id.clone(), ..Default::default() });
        let mut life = None;
        let mut scope = state.head.as_ref().and_then(|head| head.scope.clone());
        match entry {
            Entry::Head(change) => {
                if change.kind == ChangeKind::RowDue { return Ok(Applied::Consumed); }
                let (mut event, latest) = self.lifecycle(log, change, &id)?;
                if let Some(proto::pool_watch_lifecycle::Detail::Due(due)) = &mut event.detail {
                    let certificate = grant.client_certificate().ok_or(Reason::Forbidden(Empty {}))?;
                    let chain = self.roots.issue_due(node.access.cell(), self.pool.as_str(), change.db.db.0.to_be_bytes(), certificate, now)
                        .await.map_err(|error| refusal(&error))?;
                    due.ticket = serde_json::to_vec(&chain).map_err(|_| incomplete())?.into();
                }
                if let Some(head) = latest {
                    if !links_head(log, &change.db, &state, change, &head)? { return Ok(Applied::AwaitingPredecessor); }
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
                        Detail::Restored(_) | Detail::Due(_) | Detail::RootsRotated(_) | Detail::Forked(_) => (None, None),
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
                match seal_step(log, &state, change)? {
                    SealStep::Wait => return Ok(Applied::AwaitingPredecessor),
                    SealStep::Duplicate => return Ok(Applied::Consumed),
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
        changes.push(proto::PoolWatchChange {
            database_id: id, feed_key: entry.key().clone(), scope,
            committed: state.committed.clone(), cursor: Some(state), lifecycle: life.into_iter().collect(),
        }, CHANGE_BYTES)
    }

    fn lifecycle(&self, log: &PoolWatchLog, change: &HeadChange, id: &Bytes) -> Reply<(proto::PoolWatchLifecycle, Option<proto::PoolWatchHead>)> {
        use proto::pool_watch_lifecycle::Detail;
        let mut head = change.head.as_ref().map(|observed| {
            if !log.verify_head(&change.db, observed) || matches!(&observed.head.value, Head::Hot { genesis, .. } if genesis.feed_key.as_bytes() != change.feed_key.as_ref()) {
                return Err(incomplete());
            }
            wire_head(observed, &change.db, id)
        }).transpose()?;
        let cell = change.db.cell.as_str();
        let detail = match change.kind {
            ChangeKind::Forked => {
                let birth = rtdb_log::sealed_frame::SealedBirth::decode(&change.detail).map_err(|_| incomplete())?;
                if birth.witness.genesis.db != change.db || birth.witness.genesis.feed_key.as_bytes() != change.feed_key.as_ref() {
                    return Err(incomplete());
                }
                let birth = crate::protocol::seal_evidence::fork_birth(&birth).map_err(|_| incomplete())?;
                Some(Detail::Forked(birth))
            }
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
                let observed = suspension_change(change).map_err(|error| refusal(&error))?.ok_or_else(incomplete)?;
                Some(match observed {
                    SuspensionChange::Suspended(suspension) =>
                    {
                        let mut receipt = crate::lifecycle::suspension_receipt((&suspension).into(), &self.pool, cell).map_err(|error| refusal(&error))?;
                        receipt.retry_key = Bytes::new();
                        verify_suspension_seal(receipt.sealed.as_ref(), receipt.fence_cut.as_ref(), &change.db)?;
                        Detail::Suspension(receipt)
                    }
                    SuspensionChange::Resumed { resume, successor_epoch } =>
                    {
                        let mut receipt = crate::lifecycle::resumption_receipt((&resume).into(), successor_epoch, &self.pool, cell).map_err(|error| refusal(&error))?;
                        receipt.retry_key = Bytes::new();
                        if let Some(suspension) = &mut receipt.suspension { suspension.retry_key = Bytes::new(); }
                        verify_suspension_seal(receipt.sealed.as_ref(), receipt.resumed_cut.as_ref(), &change.db)?;
                        Detail::Resumption(receipt)
                    }
                })
            }
            ChangeKind::Due => {
                let due = DeadlineDue::decode(&change.detail).ok_or_else(incomplete)?;
                Some(Detail::Due(proto::Due {
                    role: due.role, at_millis: due.at, event_id: Bytes::copy_from_slice(due.token.as_bytes()),
                    range_shard: change.shard.clone(), sequence: change.sequence, ticket: Bytes::new(),
                }))
            }
            _ if head.is_some() => None,
            _ => return Err(incomplete()),
        };
        let previous_scope = change.previous_writer_epoch
            .filter(|epoch| change.head.as_ref().is_some_and(|head| head.writer_epoch != *epoch))
            .map(|writer_epoch| proto::ServingScope::placed(
                proto::ScopeRef { database_id: id.clone(), writer_epoch }, self.pool.as_str(), cell,
            ));
        let event = proto::PoolWatchLifecycle { kind: change.kind as i32, head: head.clone(), detail, previous_scope };
        Ok((event, head))
    }
}

pub(super) fn wire_head(observed: &HeadObservation, db: &DbRef, id: &Bytes) -> Reply<proto::PoolWatchHead> {
    use proto::{pool_watch_head::Head as WireHead, pool_watch_ended::{Cause, Destination, Loss, Split, Terminal, split}};
    let genesis_only = |genesis| seal_evidence(genesis, None, proto::SealKind::Covering);
    let at = observed.head.value.recorded().0;
    let head = match &observed.head.value {
        Head::Hot { genesis, .. } => WireHead::Awake(proto::AwakeHead { sealed: Some(genesis_only(genesis)) }),
        Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, last_masking }, root, basis }) => {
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
                    successors: successors.iter().map(|(db, digest)| split::Successor {
                        pool: db.pool.as_str().into(),
                        child: Some(proto::SplitChild {
                            database_id: Bytes::copy_from_slice(&db.db.0.to_be_bytes()),
                            filter_digest: Bytes::copy_from_slice(digest),
                        }),
                    }).collect(),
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
    let previous = cursor_head(log, db, state)?;
    let last = last_seal(log, db, state)?;
    log.links_head(previous, last, &observed.head.value, change.kind).map_err(|_| incomplete())
}

pub(super) fn seal_step(log: &PoolWatchLog, state: &proto::PoolWatchDatabaseCursor, entry: &KeeperWatchEntry) -> Reply<SealStep> {
    let prior = last_seal(log, &entry.genesis.db, state)?;
    if !log.verify_keeper_entry(entry) { return Err(incomplete()); }
    let current = cursor_head(log, &entry.genesis.db, state)?;
    rtdb_cell::pool_watch::seal_step(current, prior, entry).map_err(|_| incomplete())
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
        WireHead::Parked(parked) if parked.through == at.0 => Head::Cold(logkeeper_contract::ColdImage {
            root: parked.root.clone(),
            cut: logkeeper_contract::Cut {
                through: at, chain: parked.chain.as_ref().try_into().map_err(|_| incomplete())?, last_masking: Lsn(parked.last_masking),
            },
            basis: RootBasis::decode(&parked.basis).ok_or_else(incomplete)?,
        }),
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
                    let successors: Vec<(DbRef, [u8; 32])> = split.successors.iter().map(|successor| {
                        let child = successor.child.as_ref().ok_or_else(incomplete)?;
                        let id = u128_of(&child.database_id).map(DbId).ok_or_else(incomplete)?;
                        let pool = PoolId::new(&successor.pool).ok_or_else(incomplete)?;
                        let digest = child.filter_digest.as_ref().try_into().map_err(|_| incomplete())?;
                        Ok((DbRef { cell: db.cell.clone(), pool, db: id }, digest))
                    }).collect::<Reply<Vec<_>>>()?;
                    if !(1..=logkeeper_contract::MAX_SPLIT_SUCCESSORS).contains(&successors.len())
                        || successors.iter().any(|(successor, _)| successor.same_database(db))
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
    let version = HeadVersion(last.version);
    let head = HeadObservation::from_parts(
        Versioned { value, version, annex: Bytes::new() }, coordinates.writer_epoch, version, Default::default(),
    );
    if head.head.value.recorded() != at || !log.verify_head(db, &head) { return Err(incomplete()); }
    Ok(Some(head.head.value))
}

fn last_seal(log: &PoolWatchLog, db: &DbRef, state: &proto::PoolWatchDatabaseCursor) -> Reply<Option<(SegmentGenesis, BatchSeal)>> {
    state.last.as_ref().map(|evidence| {
        let (genesis, seal) = decode(evidence, None).map_err(|_| incomplete())?;
        let seal = seal.ok_or_else(incomplete)?;
        if &genesis.db != db || !log.verify_genesis(&genesis) || VerifiedSeal::verify(&genesis, &seal).is_err() { return Err(incomplete()); }
        Ok((genesis, seal))
    }).transpose()
}

fn verify_suspension_seal(evidence: Option<&proto::SealEvidence>, cut: Option<&proto::Cut>, db: &DbRef) -> Reply<()> {
    let cut = cut.ok_or_else(incomplete)?;
    if cut.position == 0 { return Ok(()); }
    let (genesis, seal) = decode(evidence.ok_or_else(incomplete)?, None).map_err(|_| incomplete())?;
    let seal = seal.ok_or_else(incomplete)?;
    if &genesis.db != db || !seal.holds(Lsn(cut.position)) || VerifiedSeal::verify(&genesis, &seal).is_err() {
        return Err(incomplete());
    }
    Ok(())
}

fn interval(range: &proto::FeedKeyInterval) -> FeedInterval {
    FeedInterval { start: range.start.to_vec(), end: range.end.as_ref().map(|end| end.to_vec()) }
}

async fn collect_owner_pages(
    mut sources: Vec<PageSource>, pages: impl futures::Stream<Item = Reply<PageSource>>,
) -> Reply<Vec<PageSource>> {
    futures::pin_mut!(pages);
    // Row watches recover from expiry by sampling a new position for the
    // whole selection. A sibling still backfilling must force a retry from
    // the old position, even when its reply follows a scoped expiry.
    let mut expired = None;
    while let Some(page) = pages.next().await {
        match page {
            Ok(source) => sources.push(source),
            Err(reason @ Reason::CursorExpired(_)) => { expired.get_or_insert(reason); }
            Err(reason) => return Err(reason),
        }
    }
    expired.map_or(Ok(sources), Err)
}

fn owner_queries<'a>(
    shards: impl IntoIterator<Item = &'a str>, ranges: &[FeedInterval],
) -> Vec<(FeedInterval, FeedInterval)> {
    use rtdb_log::head_feed::{shard_interval, valid_shard};

    let shards: BTreeSet<_> = shards.into_iter().filter(|shard| valid_shard(shard)).collect();
    shards.iter()
        .filter(|shard| !shards.contains(format!("{shard}0").as_str()) && !shards.contains(format!("{shard}1").as_str()))
        .filter_map(|shard| shard_interval(shard))
        .flat_map(|shard| ranges.iter().filter_map(move |range| {
            let selected = shard.intersect(range)?;
            Some((shard.clone(), selected))
        }))
        .collect::<BTreeSet<_>>().into_iter().collect()
}

fn keeper_range(range: &FeedInterval) -> Reply<FeedKeyRange> {
    let start = FeedKey::new(range.start.clone()).ok_or_else(incomplete)?;
    let end = range.end.as_ref().map(|end| FeedKey::new(end.clone()).ok_or_else(incomplete)).transpose()?;
    Ok(FeedKeyRange { start, end })
}

fn owner_cursor(scope: &Scope, cursor: &proto::KeeperFeedCursor) -> Option<OwnerCursor> {
    let shard = keeper_range(&interval(cursor.shard.as_ref()?)).ok()?;
    Some(OwnerCursor {
        stream: AdvanceStream { scope: scope.clone(), range: shard },
        owner: KeeperId(u128_of(&cursor.owner_id)?),
        generation: u128_of(&cursor.generation)?,
        seq: cursor.seq,
    })
}

fn saved_owner(prior: &proto::PoolWatchPosition, stream: &AdvanceStream, range: &FeedInterval) -> Option<OwnerCursor> {
    let mut best: Option<OwnerCursor> = None;
    for wire in &prior.keeper_streams {
        if !wire.interval.as_ref().is_some_and(|covered| interval(covered).covers(range)) {
            continue;
        }
        let Some(cursor) = owner_cursor(&stream.scope, wire) else { continue };
        if cursor.stream.range.covers(&stream.range)
            && best.as_ref().is_none_or(|held| held.stream.range.covers(&cursor.stream.range))
        {
            best = Some(cursor);
        }
    }
    best
}

fn keeper_cursor(range: &FeedInterval, cursor: &OwnerCursor) -> proto::KeeperFeedCursor {
    let shard = &cursor.stream.range;
    proto::KeeperFeedCursor {
        owner_id: Bytes::copy_from_slice(&cursor.owner.0.to_be_bytes()),
        generation: Bytes::copy_from_slice(&cursor.generation.to_be_bytes()),
        seq: cursor.seq,
        shard: Some(proto::FeedKeyInterval {
            start: shard.start.as_bytes().to_vec().into(),
            end: shard.end.as_ref().map(|end| end.as_bytes().to_vec().into()),
        }),
        interval: Some(proto::FeedKeyInterval { start: range.start.clone().into(), end: range.end.clone().map(Into::into) }),
    }
}

fn u128_of(bytes: &[u8]) -> Option<u128> {
    Some(u128::from_be_bytes(bytes.try_into().ok()?))
}

fn incomplete() -> Reason { Reason::IncompleteHistory(Empty {}) }
fn head_feed_refusal(error: HeadFeedError) -> Reason {
    match error {
        HeadFeedError::Retired | HeadFeedError::HistoryLoss(_) => expired(),
        HeadFeedError::Refused(error) => refusal(&keeper_refusal(error)),
    }
}

fn keeper_expired(interval: &FeedInterval, floor: &OwnerCursor) -> Reason {
    Reason::CursorExpired(proto::refusal::CursorExpired {
        keeper_feed_floor: Some(keeper_cursor(interval, floor)),
        ..Default::default()
    })
}

fn expired() -> Reason { Reason::CursorExpired(proto::refusal::CursorExpired::default()) }

mod pool_feed;
mod replay;
mod row_feed;
mod subscription;


#[cfg(test)]
mod page_changes_tests {
    use super::*;

    #[test]
    fn keeper_expiry_names_its_interval_and_exclusive_floor() {
        let id = Bytes::copy_from_slice(&7_u128.to_be_bytes());
        let range = FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) };
        let scope = Scope {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_contract::PoolId::new("pool").unwrap(),
        };
        let stream = AdvanceStream { scope: scope.clone(), range: keeper_range(&range).unwrap() };
        let cursor = OwnerCursor { stream, owner: KeeperId(7), generation: 9, seq: 42 };
        let refusal = keeper_expired(&range, &cursor);
        let Reason::CursorExpired(expired) = refusal else { panic!("expected cursor expiry") };
        assert_eq!(expired.floor, None);
        let floor = expired.keeper_feed_floor.unwrap();
        assert_eq!(floor.owner_id, id);
        assert_eq!(owner_cursor(&scope, &floor), Some(cursor));
        assert_eq!(interval(floor.interval.as_ref().unwrap()), range);
    }

    #[tokio::test]
    async fn pool_watch_retries_a_busy_shard_before_recovering_an_expired_sibling() {
        let range = FeedInterval::root(b'a');
        let stream = AdvanceStream {
            scope: Scope {
                cell: logkeeper_contract::CellId::new("cell").unwrap(),
                pool: logkeeper_contract::PoolId::new("pool").unwrap(),
            },
            range: keeper_range(&range).unwrap(),
        };
        let floor = OwnerCursor { stream, owner: KeeperId(7), generation: 9, seq: 42 };
        let expired = keeper_expired(&range, &floor);
        let busy = refusal(&keeper_refusal(logkeeper_contract::Refusal::Busy));
        assert_eq!(busy, Reason::Unavailable(Empty {}));
        for replies in [[expired.clone(), busy.clone()], [busy.clone(), expired.clone()]] {
            let pages = stream::iter(replies.map(Err));
            assert_eq!(collect_owner_pages(Vec::new(), pages).await.err(), Some(busy.clone()));
        }
        let pages = stream::iter([Err(expired.clone())]);
        assert_eq!(collect_owner_pages(Vec::new(), pages).await.err(), Some(expired));
    }

    #[test]
    fn owner_queries_address_only_intersecting_leaves() {
        let selection = FeedInterval { start: b"a".to_vec(), end: Some(b"aa".to_vec()) };
        let queries = owner_queries(["61", "610", "611", "62"], std::slice::from_ref(&selection));
        assert_eq!(queries, vec![
            (FeedInterval { start: b"a".to_vec(), end: Some(b"a\0".to_vec()) },
                FeedInterval { start: b"a".to_vec(), end: Some(b"a\0".to_vec()) }),
            (FeedInterval { start: b"a\0".to_vec(), end: Some(b"b".to_vec()) },
                FeedInterval { start: b"a\0".to_vec(), end: Some(b"aa".to_vec()) }),
        ]);
    }

    #[test]
    fn narrower_selection_sends_the_saved_parent_owner_and_position() {
        let scope = Scope {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_contract::PoolId::new("pool").unwrap(),
        };
        let parent = FeedInterval::root(b'a');
        let child = FeedInterval { start: b"aa".to_vec(), end: Some(b"az".to_vec()) };
        let held = OwnerCursor {
            owner: KeeperId(17), seq: 315, generation: 900,
            stream: AdvanceStream { scope: scope.clone(), range: keeper_range(&parent).unwrap() },
        };
        let prior = proto::PoolWatchPosition {
            keeper_streams: vec![keeper_cursor(&parent, &held)], ..Default::default()
        };
        let stream = AdvanceStream { scope, range: keeper_range(&child).unwrap() };
        assert_eq!(saved_owner(&prior, &stream, &child), Some(held));
    }

    #[test]
    fn page_budget_counts_accumulated_lifecycle_and_preserves_the_previous_change() {
        let change = proto::PoolWatchChange {
            database_id: Bytes::from_static(b"database"),
            lifecycle: vec![proto::PoolWatchLifecycle { kind: ChangeKind::Due as i32, ..Default::default() }],
            ..Default::default()
        };
        let limit = proto::PoolWatchPage { changes: vec![change.clone()], ..Default::default() }.encoded_len();
        let mut changes = PageChanges::default();
        assert!(matches!(changes.push(change.clone(), limit), Ok(Applied::Consumed)));
        assert!(matches!(changes.push(change.clone(), limit), Ok(Applied::PageFull)));
        assert_eq!(changes.bytes, limit);
        assert_eq!(changes.by_database[&change.database_id].value, change);
    }
}

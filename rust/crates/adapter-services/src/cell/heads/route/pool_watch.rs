#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_watch_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_domain::{feed_key::FeedInterval, time::TimeOracle};
use rtdb_log::{CommittedPacket, State, StorageRefusal};
use prost::Message;

use crate::protocol::change_feed::{MAX_GRPC_MESSAGE_BYTES, feed_item_bytes_refusal};
use crate::protocol::{decode::cell::PoolWatchSelection, seal_evidence::{birth_opening, fork_birth}};
use rtdb_budget::memory::MemoryReservation;
use rtdb_cell::head_access::Db;
use rtdb_pool_feed::{
    Claim, FeedChange, FeedChangeKind, FeedPageEnd, FeedPollError, FeedPosition, FeedSelection, HeadEnd, HeadSweeps, PoolFeed,
};
use bijection_effects::{Monotonic, WallClock};
use rtdb_frame_evidence::frame_header::FrameCoordinates;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_trust::acl::{AccessTarget};
use rtdb_trust::session::DatabaseSession;
use rtdb_auth::policy_cache::PolicyCache;
use rtdb_trust::{
    rights::Right
};
use rtdb_storage_encoding::key_range::KeyRange;

use super::{page_step::{Room, room}, reach_step::{PoolHeld, PoolReach, pool_reach}, told_step::{FeedFault, FeedTold, feed_told}};
use super::*;
use pool_watch_step::Applied;

const PER_SOURCE: usize = 64;
const CHANGE_BYTES: usize = 4 * 1024 * 1024;
#[derive(Default)]
struct PageChanges {
    bytes: usize,
    first: Option<proto::refusal::feed_item_position::Cell>,
    by_database: BTreeMap<Bytes, EncodedChange>,
    /// The databases of this page whose audience does not admit the reader. A later page asks again, because the attach of
    /// a fork gives it its audience.
    left_out: BTreeSet<uuid::Uuid>,
}

impl PageChanges {
    fn check_transport(&self, encoded_len: usize) -> Reply<()> {
        if pool_watch_step::transport_fits(encoded_len, MAX_GRPC_MESSAGE_BYTES) {
            return Ok(());
        }
        Err(match pool_watch_step::transport_failure(self.first.clone()) {
            pool_watch_step::TransportFailure::Internal => Reason::Internal(Empty {}),
            pool_watch_step::TransportFailure::Item(item) => cell_item_bytes_refusal(item, MAX_GRPC_MESSAGE_BYTES),
        })
    }
}

fn cell_item_bytes_refusal(item: proto::refusal::feed_item_position::Cell, limit: usize) -> Reason {
    feed_item_bytes_refusal(proto::refusal::feed_item_position::Position::Cell(item), limit)
}

struct EncodedChange {
    value: proto::PoolWatchChange,
    lifecycle_bytes: usize,
    field_bytes: usize,
}

struct HeldCursor {
    cursor: proto::PoolWatchDatabaseCursor,
    /// This feed itself found that the reader may be told of the database. A cursor that a request brought proves nothing.
    /// The answer stands for the feed's life: a birth's audience never changes, and neither does the reader.
    admitted: bool,
    _memory: Option<Arc<MemoryReservation>>,
}

type DatabaseCursors = BTreeMap<Bytes, HeldCursor>;

/// A resumed head can suppress a delivery, so check its scope before comparing progress.
fn cursor_in_scope(cursor: &proto::PoolWatchDatabaseCursor, cell: &str, pool: &str) -> bool {
    let Some(head) = &cursor.head else { return false };
    let scope = head.scope.as_ref().map(|scope| (
        scope.cell == cell,
        scope.pool == pool,
        scope.r#ref.as_ref().map(|id| id.database_id == cursor.database_id),
    ));
    let cut = |cut: &proto::Cut| (cut.database_id == cursor.database_id, cut.told().is_ok());
    pool_watch_step::resume_scope(scope)
        && pool_watch_step::resume_cuts(head.cut.as_ref().map(cut), cursor.committed.as_ref().map(cut))
}

fn requested_cursors(cursors: Vec<proto::PoolWatchDatabaseCursor>, cell: &str, pool: &str) -> Reply<DatabaseCursors> {
    if !cursors.iter().all(|cursor| cursor_in_scope(cursor, cell, pool)) {
        return Err(Reason::InvalidRequest(Default::default()));
    }
    Ok(database_cursors(cursors))
}

fn database_cursors(cursors: Vec<proto::PoolWatchDatabaseCursor>) -> DatabaseCursors {
    cursors
        .into_iter()
        .map(|cursor| (cursor.database_id.clone(), HeldCursor { cursor, admitted: false, _memory: None }))
        .collect()
}

fn take_lifecycle(value: &mut proto::PoolWatchChange) -> (Vec<proto::PoolWatchLifecycle>, usize) {
    let encoded = value.encoded_len();
    let lifecycle = std::mem::take(&mut value.lifecycle);
    (lifecycle, encoded - value.encoded_len())
}

impl PageChanges {
    fn cursor<'a>(&'a self, prior: &'a DatabaseCursors, id: &[u8]) -> Option<&'a proto::PoolWatchDatabaseCursor> {
        self.by_database
            .get(id)
            .and_then(|change| change.value.cursor.as_ref())
            .or_else(|| prior.get(id).map(|held| &held.cursor))
    }

    /// The cursor to advance for `id`. A database that this feed has not told yet begins with an empty one.
    fn opened(&self, prior: &DatabaseCursors, id: &Bytes) -> proto::PoolWatchDatabaseCursor {
        self.cursor(prior, id).cloned()
            .unwrap_or_else(|| proto::PoolWatchDatabaseCursor { database_id: id.clone(), ..Default::default() })
    }

    fn push(
        &mut self, mut value: proto::PoolWatchChange, item: proto::refusal::feed_item_position::Cell,
        target: usize, transport_bytes: usize,
    ) -> Reply<Applied> {
        let previous = self.by_database.get(&value.database_id);
        let (new_lifecycle, lifecycle_bytes) = take_lifecycle(&mut value);
        value.scope = value.scope.or_else(|| previous.and_then(|change| change.value.scope.clone()));
        let (prior_lifecycle, prior_field) = pool_watch_step::prior_charge(previous.map(|change| (change.lifecycle_bytes, change.field_bytes)));
        let lifecycle_bytes = lifecycle_bytes + prior_lifecycle;
        let len = value.encoded_len() + lifecycle_bytes;
        let field_bytes = 1 + prost::length_delimiter_len(len) + len;
        let bytes = self.bytes - prior_field + field_bytes;
        match room(self.first.is_none(), self.bytes, bytes, target, transport_bytes) {
            Room::Takes => { self.first.get_or_insert(item); }
            Room::Full => return Ok(Applied::PageFull),
            Room::TooLarge => return Err(cell_item_bytes_refusal(item, transport_bytes)),
        }
        self.record_change(EncodedChange { value, lifecycle_bytes, field_bytes }, new_lifecycle);
        self.bytes = bytes;
        Ok(Applied::Consumed)
    }

    fn record_change(&mut self, mut change: EncodedChange, new_lifecycle: Vec<proto::PoolWatchLifecycle>) {
        let value = &mut change.value;
        let id = value.database_id.clone();
        if let Some(previous) = self.by_database.remove(&id) {
            value.lifecycle = previous.value.lifecycle;
        }
        value.lifecycle.extend(new_lifecycle);
        self.by_database.insert(id, change);
    }
}

struct ReadPage {
    page: proto::PoolWatchPage,
    full: bool,
    position: FeedPosition,
    first: Option<proto::refusal::feed_item_position::Cell>,
}

/// One feed read whose every change is applied to the page: its `position` is never past an
/// undelivered change, so a reader resuming from it loses nothing.
struct AppliedPage {
    changes: PageChanges,
    /// The position the read started after.
    from: FeedPosition,
    position: FeedPosition,
    end: FeedPageEnd,
}

/// What the birth of a database adds to its change.
type BirthTold = (Option<FrameCoordinates>, Option<proto::pool_watch_lifecycle::Detail>);

/// Whom changes are applied for, and within which intervals.
#[derive(Clone, Copy)]
struct FeedReader<'a> {
    node: &'a NodeHeads,
    principal: &'a Principal,
    capability: &'a DatabaseSession,
    ranges: &'a [FeedInterval],
}

/// What one feed read is applied for.
struct FeedRead<'a> {
    feed: &'a PoolFeed,
    reader: FeedReader<'a>,
    database: Option<uuid::Uuid>,
    cursors: &'a DatabaseCursors,
}

pub struct PoolWatch {
    pub(super) pool: String,
    pub(super) monotonic: Arc<dyn Monotonic>,
    pub(super) wall: Arc<dyn WallClock>,
    /// The time of the keepers, which bounds what a sweep of head reads may claim.
    pub(super) time: Arc<dyn TimeOracle>,
    pub(super) roots: Arc<PolicyCache>,
}

impl PoolWatch {
    pub fn new(
        pool: String,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        time: Arc<dyn TimeOracle>,
        roots: Arc<PolicyCache>,
    ) -> Self {
        Self { pool, monotonic, wall, time, roots }
    }

    /// Mints the release of one directory page under the caller's `renewed` chain.
    pub(super) fn release_directory(
        &self, node: &NodeHeads, renewed: Renewed<'_>, page: DirectoryRead<'_>,
    ) -> Reply<()> {
        let capability = renewed.role_session().ok_or_else(|| Reason::Unauthorized(Default::default()))?;
        let (sampled, now) = (self.monotonic.now(), self.wall.now());
        capability.authorize_directory_page(node.access.cell(), page, now)
            .and_then(|permit| permit.check_page(sampled, now))
            .map_err(|error| refusal(&error))
    }

    fn release_feed(&self, node: &NodeHeads, renewed: Renewed<'_>, ranges: &[KeyRange]) -> Reply<()> {
        self.release_directory(node, renewed, DirectoryRead::Feed { pool: &self.pool, ranges })
    }

    pub(super) async fn position(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        request: DecodedFeedPosition,
    ) -> Reply<proto::PoolWatchPosition> {
        let target_ranges = key_ranges(&request.intervals)?;
        self.admit(node, principal, request.pool.as_str(), AccessTarget::Feed(&target_ranges))?;
        let feed = node
            .access
            .pool_feed(&self.pool)
            .ok_or(Reason::Unavailable(Empty {}))?;
        let feed_pos = feed.lookup().await.map_err(feed_poll_refusal)?;
        let encoded = feed_pos.encode().map_err(|error| refusal(&error))?;
        let position = proto::PoolWatchPosition {
            cell: node.access.cell().into(),
            pool: self.pool.clone(),
            intervals: request.intervals.into_iter().map(|range| proto::FeedKeyInterval {
                start: range.start.into(), end: range.end.map(Into::into),
            }).collect(),
            root_set_version: self.roots.versions().cell,
            feed_position: encoded.into(),
        };
        self.release_feed(node, node.renewed(principal).await?, &target_ranges)?;
        Ok(position)
    }

    fn admit(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        pool: &str,
        target: AccessTarget<'_>,
    ) -> Reply<DatabaseSession> {
        let capability = principal.role_session();
        let reads = capability.map(|capability| Ok(capability.rights_on(target, self.wall.now())?.contains(Right::Read)));
        self.require_reach(node, pool, capability, reads)?;
        capability.cloned().ok_or(Reason::Forbidden(Empty {}))
    }

    /// Refuses a read of `pool` that `capability` does not reach. `reads` says whether it holds Read on what is asked.
    pub(super) fn require_reach(
        &self, node: &NodeHeads, pool: &str, capability: Option<&DatabaseSession>, reads: Option<Result<bool>>,
    ) -> Reply<()> {
        let held = capability.zip(reads.as_ref()).map(|(capability, reads)| self.held(node, capability, pool_watch_step::read_grant(reads)));
        match (pool_reach(in_pool(pool, self.pool.as_str()), held), reads) {
            (PoolReach::Served, _) => Ok(()),
            (PoolReach::NotThisPool, _) => Err(Reason::InvalidRequest(Default::default())),
            (PoolReach::Unjudged, Some(Err(error))) => Err(refusal(&error)),
            (PoolReach::Forbidden | PoolReach::Unjudged, _) => Err(Reason::Forbidden(Empty {})),
        }
    }

    fn held(&self, node: &NodeHeads, capability: &DatabaseSession, reads: Option<bool>) -> PoolHeld {
        PoolHeld {
            cell: capability.cell().as_str() == node.access.cell(),
            pool: in_pool(capability.pool().as_str(), self.pool.as_str()),
            reads,
        }
    }

    pub(super) async fn poll(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        request: DecodedPoolWatch,
    ) -> Reply<Cleared<proto::PoolWatchPage>> {
        // One poll reads no head, so it could only stay silent about a database asked for by id.
        if !pool_watch_step::poll_supported(request.follow.len()) { return Err(Reason::InvalidRequest(Default::default())); }
        let cursors = requested_cursors(request.databases, node.access.cell(), &self.pool)?;
        let ranges = key_ranges(&request.feed.intervals)?;
        if !principal.has_role_session() { return Err(Reason::Forbidden(Empty {})); }
        let read = self.poll_interval(node, principal, request.feed, None, &cursors).await?;
        self.release_feed(node, node.renewed(principal).await?, &ranges)?;
        Ok(Cleared::unerasable(read.page, NoErasable::Directory))
    }

    /// Reads one feed page from `start` and applies its changes. A page that fills before its
    /// last change is read again with a smaller limit, so the returned position never passes a
    /// change the page does not carry.
    async fn read_applied(&self, read: &FeedRead<'_>, start: Option<&FeedPosition>) -> Reply<AppliedPage> {
        let from = match start {
            Some(start) => start.clone(),
            None => read.feed.lookup().await.map_err(feed_poll_refusal)?,
        };
        let selection = read.database.map_or_else(
            || FeedSelection::Intervals(read.reader.ranges.to_vec()), FeedSelection::Database,
        );
        let mut limit = PER_SOURCE;
        loop {
            let page = read.feed.read_page(&selection, Some(&from), limit).await.map_err(feed_poll_refusal)?;
            let mut changes = PageChanges::default();
            let full_at = self.apply_page_changes(read, &page.changes, &mut changes).await?;
            match pool_watch_step::page_prefix(full_at, limit).map_err(|()| incomplete())? {
                Some(prefix) => limit = prefix,
                None => return Ok(AppliedPage { changes, from, position: page.position, end: page.end }),
            }
        }
    }

    /// Return the original page index of the first spill, counting even changes outside the subscription.
    async fn apply_page_changes(
        &self, read: &FeedRead<'_>, page: &[FeedChange], changes: &mut PageChanges,
    ) -> Reply<Option<usize>> {
        let selected = read.database.map(|id| id.as_u128());
        for (index, change) in page.iter().enumerate() {
            if !pool_watch_step::includes_database(selected, change.db.db.as_u128()) {
                continue;
            }
            match self.apply_told(&read.reader, change, read.cursors, changes).await? {
                Applied::Consumed => {}
                Applied::PageFull => return Ok(Some(index)),
            }
        }
        Ok(None)
    }

    fn poll_interval<'a>(
        &'a self,
        node: &'a NodeHeads,
        principal: &'a Principal,
        request: PoolWatchSelection,
        database: Option<uuid::Uuid>,
        cursors: &'a DatabaseCursors,
    ) -> futures::future::BoxFuture<'a, Reply<ReadPage>> {
        Box::pin(async move {
            let ranges = &request.intervals;
            let target_ranges = key_ranges(ranges)?;
            let Some(first) = ranges.first() else { return Err(Reason::InvalidRequest(Default::default())) };
            let target = database.map_or(AccessTarget::Feed(&target_ranges), |db| AccessTarget::FeedOf {
                id: *db.as_bytes(),
                birth_key: &first.start,
            });
            let capability = self.admit(node, principal, request.pool.as_str(), target)?;
            let feed = node
                .access
                .pool_feed(&self.pool)
                .ok_or(Reason::Unavailable(Empty {}))?;
            let prior_pos = request_position(node.access.cell(), &request)?;
            let read = FeedRead {
                feed,
                reader: FeedReader { node, principal, capability: &capability, ranges },
                database,
                cursors,
            };
            let applied = self.read_applied(&read, prior_pos).await?;
            self.poll_response(node, &capability, request, database, applied)
        })
    }

    fn poll_response(
        &self, node: &NodeHeads, capability: &DatabaseSession, request: PoolWatchSelection,
        database: Option<uuid::Uuid>, applied: AppliedPage,
    ) -> Reply<ReadPage> {
        let ranges = &request.intervals;
        let full = applied.end == FeedPageEnd::More;
        let mut changes = applied.changes;
        let encoded = applied.position.encode().map_err(|error| refusal(&error))?;
        // One poll reads no head of its own, so it claims nothing.
        let shard_horizons = wire_horizons(ranges, &HeadSweeps::new());
        let position = proto::PoolWatchPosition {
            cell: node.access.cell().into(),
            pool: self.pool.clone(),
            intervals: request.intervals.into_iter().map(subscription::store_interval).collect(),
            root_set_version: self.roots.versions().cell,
            feed_position: encoded.into(),
        };
        capability.check(self.wall.now()).map_err(|error| refusal(&error))?;
        let wire_changes = std::mem::take(&mut changes.by_database).into_values().map(|change| change.value).collect();
        let mut page = proto::PoolWatchPage {
            changes: wire_changes,
            position: Some(position),
            pool_lifecycle: Vec::new(),
            not_covered: Vec::new(),
            shard_horizons,
            from_feed_position: position_bytes(Some(&applied.from))?,
            seal: Bytes::new(),
            listed: None,
        }.counted();
        // One database's part is read for a subscription, whose events carry their own evidence.
        if pool_watch_step::needs_page_signature(database) {
            self.state_page(node, capability, &mut page)?;
        }
        changes.check_transport(prost::encoding::message::encoded_len(1, &page))?;
        Ok(ReadPage { page, full, position: applied.position, first: changes.first })
    }

    /// Has the pool signer state `page` for the intervals its position names, which are the registered ones.
    fn state_page(
        &self, node: &NodeHeads, capability: &DatabaseSession, page: &mut proto::PoolWatchPage,
    ) -> Reply<()> {
        use rtdb_adapter_api::evidence::answer::{Origin, seal_pool_page};
        let Some(signer) = capability.stating_signer().map_err(|error| refusal(&error))? else { return Ok(()) };
        let registered = page.position.as_ref().map(|position| position.intervals.clone()).unwrap_or_default();
        let origin = Origin { cell: node.access.cell(), pool: &self.pool };
        seal_pool_page(page, &registered, origin, &signer).map_err(|error| refusal(&error))
    }

    /// Applies one head change to its database's cursor and to the page. A change states the whole head and the committed end
    /// that one bracketed read of the standing and the log gave, so it stands without the changes before it.
    ///
    /// Coverage names no tenant, so an advance of a database whose audience does not admit the reader is left out: it would
    /// tell that the database exists and when it is written, which the head answers and a subscription refuse. The audience
    /// is asked where they ask it ([`Self::member_birth_key`]), once per database and feed while it admits. A dropped
    /// database keeps its birth record as long as its drop record is retained, so its end is still told.
    async fn apply_feed_change(
        &self,
        reader: &FeedReader<'_>,
        change: &FeedChange,
        cursors: &DatabaseCursors,
        changes: &mut PageChanges,
    ) -> Reply<Applied> {
        let FeedReader { node, principal, .. } = *reader;
        let database = change.db.db;
        let id = Bytes::copy_from_slice(database.as_bytes());
        if !pool_watch_step::considers_change(self.reads_change(reader, change)?, changes.left_out.contains(&database)) {
            return Ok(Applied::Consumed);
        }
        if pool_watch_step::needs_audience(cursors.get(&id).map(|held| held.admitted), changes.by_database.contains_key(&id))
            && self.member_birth_key(node, principal, database).await.map_err(|error| refusal(&error))?.is_none()
        {
            changes.left_out.insert(database);
            return Ok(Applied::Consumed);
        }
        let mut state = changes.opened(cursors, &id);
        let head = wire_head(change)?;
        advance_cursor(&mut state, change, &head)?;
        self.publish(reader, change, id, state, head, changes)
    }

    /// Whether `change` lies in the intervals that are asked for. The capability has to read the feed of one that does.
    fn reads_change(&self, reader: &FeedReader<'_>, change: &FeedChange) -> Reply<bool> {
        if !reader.ranges.iter().any(|range| range.contains(&change.feed_key)) { return Ok(false); }
        let target = AccessTarget::FeedOf { id: change.db.db.into_bytes(), birth_key: &change.feed_key };
        let rights = reader.capability.rights_on(target, self.wall.now()).map_err(|error| refusal(&error))?;
        if !rights.contains(Right::Read) { return Err(Reason::Forbidden(Empty {})); }
        Ok(true)
    }

    /// The versions that a birth opens, and the detail of a forked one. A change without a recorded birth has neither.
    fn birth_told(change: &FeedChange) -> Reply<BirthTold> {
        let Some(birth) = &change.birth else { return Ok((None, None)) };
        let packet = CommittedPacket::decode(birth.clone()).map_err(|_| incomplete())?;
        if packet.database().uuid() != change.db.db { return Err(incomplete()); }
        let header = birth_opening(&packet).map_err(|_| incomplete())?.header;
        let line = header.coordinates().map_err(|_| incomplete())?;
        let detail = if header.birth().and_then(rtdb_history::lineage::Birth::forked).is_some() {
            Some(proto::pool_watch_lifecycle::Detail::Forked(fork_birth(&packet).map_err(|_| incomplete())?))
        } else {
            None
        };
        Ok((Some(line), detail))
    }

    /// Puts a change on the page, with the cursor that it leads to.
    fn publish(
        &self, reader: &FeedReader<'_>, change: &FeedChange, id: Bytes, state: proto::PoolWatchDatabaseCursor,
        head: proto::PoolWatchHead, changes: &mut PageChanges,
    ) -> Reply<Applied> {
        let FeedReader { capability, .. } = *reader;
        let database = change.db.db;
        let (line, detail) = Self::birth_told(change)?;
        let event = wire_event(&change.kind, head, detail);
        let scope = state.head.as_ref().and_then(|h| h.scope.clone());
        let committed = state.committed.as_ref().map(proto::Cut::told).transpose().map_err(|_| incomplete())?;
        let committed_version = line.zip(committed)
            .map(|(line, cut)| line.version(Lsn(cut.position)).map(|version| version.0))
            .transpose()
            .map_err(|_| incomplete())?;
        capability.check(self.wall.now()).map_err(|error| refusal(&error))?;
        let applied = changes.push(
            proto::PoolWatchChange {
                database_id: id,
                feed_key: change.feed_key.clone(),
                scope,
                committed: state.committed.clone(),
                committed_version,
                cursor: Some(state),
                lifecycle: vec![event],
            },
            proto::refusal::feed_item_position::Cell {
                database_id: Bytes::copy_from_slice(database.as_bytes()),
                head_version: change.head_version,
                source_id: change.source_id,
                source_sequence: change.source_seq,
            },
            CHANGE_BYTES,
            MAX_GRPC_MESSAGE_BYTES,
        )?;
        Ok(applied)
    }

}


/// A position as the wire carries it, empty for none.
fn position_bytes(position: Option<&FeedPosition>) -> Reply<Bytes> {
    position.map_or(Ok(Bytes::new()), |position| position.encode().map(Bytes::from).map_err(|error| refusal(&error)))
}

/// `detail` is the birth of a fork, and an event that carries it is told as FORKED. Every other kind goes out without a detail,
/// and a reader may refuse one that has it.
fn wire_event(
    kind: &FeedChangeKind, head: proto::PoolWatchHead, detail: Option<proto::pool_watch_lifecycle::Detail>,
) -> proto::PoolWatchLifecycle {
    proto::PoolWatchLifecycle {
        kind: wire_change_kind(kind, detail.is_some()) as i32,
        head: Some(head),
        detail,
        previous_scope: None,
    }
}

fn wire_change_kind(kind: &FeedChangeKind, forked: bool) -> proto::pool_watch_lifecycle::Kind {
    use proto::pool_watch_lifecycle::Kind;
    let ordinary = match kind {
        FeedChangeKind::Hot => Kind::Woken,
        FeedChangeKind::Cold { .. } | FeedChangeKind::Quarantined => Kind::Parked,
        FeedChangeKind::Suspended => Kind::Suspended,
        FeedChangeKind::Resuming => Kind::Resumed,
        FeedChangeKind::Ended(end) => ended_kind(end),
    };
    pool_watch_step::lifecycle(forked, ordinary, Kind::Forked)
}

fn ended_kind(end: &HeadEnd) -> proto::pool_watch_lifecycle::Kind {
    use proto::pool_watch_lifecycle::Kind;
    match end {
        HeadEnd::Lost { .. } => Kind::Lost,
        HeadEnd::Dropped => Kind::Dropped,
        HeadEnd::Decided { .. } => Kind::Continued,
    }
}

/// How the wire tells an end in `pool`. A loss is declared in the pool where its successor is born. The kind of the lifecycle
/// event tells a drop from a terminal seal.
fn ended_cause(end: &HeadEnd, pool: &str) -> proto::pool_watch_ended::Cause {
    use proto::pool_watch_ended::{Cause, Destination, Loss, Terminal};
    match end {
        HeadEnd::Lost { successor } => Cause::Lost(Loss {
            successor: successor.map(|to| Destination { pool: pool.into(), database_id: Bytes::copy_from_slice(&to.0) }),
        }),
        HeadEnd::Dropped | HeadEnd::Decided { .. } => Cause::Terminal(Terminal::default()),
    }
}

/// The head that `change` tells. A log that takes no record any more has an end in the standing, and without it no head.
pub(super) fn wire_head(change: &FeedChange) -> Reply<proto::PoolWatchHead> {
    let (database_id, pool) = (Bytes::copy_from_slice(change.db.db.as_bytes()), change.db.pool.name.as_str());
    let through = change.through.0;
    let head = watch_head_kind(change, pool, through)?;
    Ok(proto::PoolWatchHead {
        version: change.head_version,
        head: Some(head),
        scope: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: change.writer_epoch },
            pool, change.db.cell.as_str(),
        )),
        cut: Some(proto::Cut { database_id, position: Some(through), time_micros: None }),
        ..Default::default()
    })
}

fn watch_head_kind(change: &FeedChange, pool: &str, through: u64) -> Reply<proto::pool_watch_head::Head> {
    use proto::pool_watch_head::Head as WireHead;
    let head = match (&change.kind, &change.state) {
        (FeedChangeKind::Ended(end), _) => WireHead::Ended(proto::PoolWatchEnded {
            cause: Some(ended_cause(end, pool)), ..Default::default()
        }),
        (_, State::Writing(_)) => WireHead::Awake(proto::AwakeHead {}),
        (_, State::Parked { digest, .. }) => WireHead::Parked(proto::ParkedHead {
            through, opaque_root_digest: Bytes::copy_from_slice(digest), evidence: None,
        }),
        (_, State::Closed { .. } | State::Lost { .. }) => return Err(incomplete()),
    };
    Ok(head)
}

/// Moves the cursor to `head`, which `change` tells. An older head leaves it. Only a declared loss takes back a position.
fn advance_cursor(state: &mut proto::PoolWatchDatabaseCursor, change: &FeedChange, head: &proto::PoolWatchHead) -> Reply<()> {
    let held = state.head.as_ref().map(|before| before.version);
    if !pool_watch_step::head_stands(held, head.version) { return Ok(()); }
    let prior = state.committed.as_ref().and_then(|cut| cut.position);
    let lost = matches!(change.kind, FeedChangeKind::Ended(HeadEnd::Lost { .. }));
    if pool_watch_step::takes_cut(prior, change.through.0, lost) {
        state.committed = Some(head.cut.clone().ok_or_else(incomplete)?);
    }
    state.head = Some(head.clone());
    Ok(())
}

/// The registered intervals, each with what `sweeps` lets a page claim of it. The only place that claims completeness.
fn wire_horizons(intervals: &[FeedInterval], sweeps: &HeadSweeps) -> Vec<proto::PoolFeedShardHorizon> {
    let claim = sweeps.claim();
    intervals.iter().map(|interval| proto::PoolFeedShardHorizon {
        interval: Some(subscription::store_interval(interval.clone())),
        complete_through_us: claim.as_ref().map(Claim::through_us),
        named_in_pages: claim.as_ref().map(Claim::pages),
    }).collect()
}

fn request_position<'a>(cell: &str, selection: &'a PoolWatchSelection) -> Reply<Option<&'a FeedPosition>> {
    let Some(prior) = &selection.prior else {
        return Ok(None);
    };
    let same_cell = prior.cell.as_str() == cell;
    let covered = selection.intervals.iter().all(|range| {
        prior.intervals.iter().any(|existing| existing.covers(range))
    });
    pool_watch_step::resume_position(same_cell, covered, prior.cursor.as_ref())
        .map_err(|()| Reason::InvalidRequest(Default::default()))
}

fn key_ranges(ranges: &[FeedInterval]) -> Reply<Vec<KeyRange>> {
    if !pool_watch_step::ranges_present(ranges.len()) {
        return Err(Reason::InvalidRequest(Default::default()));
    }
    ranges
        .iter()
        .map(|range| KeyRange::new(range.start.clone(), range.end.clone()).map_err(|_| Reason::InvalidRequest(Default::default())))
        .collect()
}

fn incomplete() -> Reason {
    Reason::IncompleteHistory(Empty {})
}

fn keeper_fault(refused: &StorageRefusal) -> FeedFault {
    match refused {
        StorageRefusal::IntegrityFault => FeedFault::Corrupted,
        StorageRefusal::Invalid => FeedFault::Malformed,
        StorageRefusal::Unauthorized => FeedFault::NotInScope,
        _ => FeedFault::Keeper,
    }
}

/// What the caller of a feed is told where the keepers refused.
fn refused_feed(refused: StorageRefusal) -> Reason {
    feed_reason(keeper_fault(&refused)).unwrap_or_else(|| refusal(&refused.anomaly()))
}

fn feed_poll_refusal(error: FeedPollError) -> Reason {
    match error {
        FeedPollError::Unread(error) => refusal(&error),
        FeedPollError::KeeperRefused(refused) => refused_feed(refused),
    }
}

/// What the caller of a feed is told of `fault`. `None` tells it the error of the keepers.
fn feed_reason(fault: FeedFault) -> Option<Reason> {
    Some(match feed_told(fault) {
        FeedTold::IncompleteHistory => incomplete(),
        FeedTold::Internal => Reason::Internal(Empty {}),
        FeedTold::Forbidden => Reason::Forbidden(Empty {}),
        FeedTold::Error => return None,
    })
}

mod head_reads;
mod pool_feed;
mod subscription;

#[cfg(test)]
mod page_changes_tests {
    use super::*;

    #[test]
    fn a_keeper_refusal_is_told_by_what_it_says_of_the_request_and_the_log() {
        for (refused, told) in [
            (StorageRefusal::Unauthorized, Reason::Forbidden(Empty {})),
            (StorageRefusal::IntegrityFault, incomplete()),
            (StorageRefusal::Invalid, Reason::Internal(Empty {})),
        ] {
            assert_eq!(feed_poll_refusal(FeedPollError::KeeperRefused(refused)), told);
        }
    }

    fn change(head_version: u64, through: u64, state: State, kind: FeedChangeKind) -> FeedChange {
        use rtdb_domain::placement::{DbRef, PoolId};
        let db = DbRef {
            cell: "cell".to_owned().try_into().unwrap(),
            pool: PoolId::new("domain".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
            db: uuid::Uuid::from_u128(5),
        };
        FeedChange {
            db, feed_key: Bytes::from_static(b"key"), head_version, writer_epoch: 3, state, through: Lsn(through),
            source_id: 0, source_seq: 0, kind, birth: None,
        }
    }

    #[test]
    fn resumed_progress_belongs_to_one_cell_pool_and_database() {
        let parked = change(2, 9, State::Parked { through: Lsn(9), digest: [7; 32] }, FeedChangeKind::Cold { through: 9 });
        let head = wire_head(&parked).unwrap();
        let cursor = proto::PoolWatchDatabaseCursor {
            database_id: Bytes::copy_from_slice(parked.db.db.as_bytes()), committed: head.cut.clone(), head: Some(head),
        };
        assert!(cursor_in_scope(&cursor, "cell", "pool"));
        assert!(!cursor_in_scope(&cursor, "elsewhere", "pool"));
        assert!(!cursor_in_scope(&cursor, "cell", "other"));
        let mut partial = cursor.clone();
        partial.committed = None;
        assert!(cursor_in_scope(&partial, "cell", "pool"));
        partial.head.as_mut().unwrap().cut = None;
        assert!(!cursor_in_scope(&partial, "cell", "pool"));
        let mut malformed = cursor.clone();
        malformed.committed.as_mut().unwrap().position = None;
        assert!(requested_cursors(vec![malformed, cursor.clone()], "cell", "pool").is_err());
        let mut unnamed = cursor.clone();
        unnamed.head.as_mut().unwrap().scope.as_mut().unwrap().r#ref = None;
        assert!(!cursor_in_scope(&unnamed, "cell", "pool"));
        let foreign = Bytes::from_static(&[8; 16]);
        let mut changed = cursor.clone();
        changed.committed.as_mut().unwrap().database_id = foreign.clone();
        assert!(!cursor_in_scope(&changed, "cell", "pool"));
        let mut changed = cursor.clone();
        changed.head.as_mut().unwrap().cut.as_mut().unwrap().database_id = foreign.clone();
        assert!(!cursor_in_scope(&changed, "cell", "pool"));
        let mut changed = cursor.clone();
        changed.head.as_mut().unwrap().scope.as_mut().unwrap().r#ref.as_mut().unwrap().database_id = foreign;
        assert!(!cursor_in_scope(&changed, "cell", "pool"));
        assert!(requested_cursors(vec![cursor, changed], "cell", "pool").is_err());
    }

    #[test]
    fn a_cursor_never_goes_back_but_for_a_declared_loss() {
        let mut cursor = proto::PoolWatchDatabaseCursor::default();
        let parked = |version, through| change(
            version, through, State::Parked { through: Lsn(through), digest: [7; 32] }, FeedChangeKind::Cold { through },
        );
        let mut at = |change: FeedChange| {
            advance_cursor(&mut cursor, &change, &wire_head(&change).unwrap()).unwrap();
            (cursor.head.as_ref().unwrap().version, cursor.committed.as_ref().unwrap().position)
        };
        assert_eq!(at(parked(2, 9)), (2, Some(9)));
        assert_eq!(at(parked(1, 12)), (2, Some(9)), "an older head says nothing");
        assert_eq!(at(parked(2, 11)), (2, Some(11)), "a commit under the same standing");
        assert_eq!(at(parked(3, 10)), (3, Some(11)));
        let successor = Some(rtdb_storage_encoding::coord::DatabaseId([2; 16]));
        let lost = change(4, 8, State::Lost { through: Lsn(8) }, FeedChangeKind::Ended(HeadEnd::Lost { successor }));
        assert_eq!(at(lost), (4, Some(8)));
    }

    #[test]
    fn a_head_states_the_root_that_it_is_parked_at_and_a_closed_log_needs_its_end() {
        use proto::pool_watch_head::Head;
        let parked = change(2, 9, State::Parked { through: Lsn(9), digest: [7; 32] }, FeedChangeKind::Suspended);
        let head = wire_head(&parked).unwrap();
        let Some(Head::Parked(told)) = head.head else { panic!("expected a parked head") };
        assert_eq!((told.through, told.opaque_root_digest.as_ref()), (9, [7; 32].as_slice()));
        assert_eq!(head.scope.unwrap().r#ref.unwrap().writer_epoch, 3);
        let closed = State::Closed { through: Lsn(9) };
        assert_eq!(wire_head(&change(3, 9, closed.clone(), FeedChangeKind::Suspended)), Err(incomplete()));
        let dropped = wire_head(&change(3, 9, closed, FeedChangeKind::Ended(HeadEnd::Dropped))).unwrap();
        assert!(matches!(dropped.head, Some(Head::Ended(_))));
    }

    #[test]
    fn only_a_database_subscription_filters_the_feed() {
        use super::pool_watch_step::includes_database;
        assert!(includes_database(None, 1));
        assert!(includes_database(Some(1), 1));
        assert!(!includes_database(Some(1), (1u128 << 96) | 1));
    }

    #[test]
    fn page_budget_counts_accumulated_lifecycle_and_preserves_the_previous_change() {
        let change = proto::PoolWatchChange {
            database_id: Bytes::from_static(b"database"),
            lifecycle: vec![proto::PoolWatchLifecycle {
                kind: proto::pool_watch_lifecycle::Kind::Created as i32,
                ..Default::default()
            }],
            ..Default::default()
        };
        let limit = proto::PoolWatchPage { changes: vec![change.clone()], ..Default::default() }.encoded_len();
        let item = proto::refusal::feed_item_position::Cell { database_id: change.database_id.clone(), ..Default::default() };
        let mut changes = PageChanges::default();
        assert!(matches!(changes.push(change.clone(), item.clone(), limit, limit), Ok(Applied::Consumed)));
        assert!(matches!(changes.push(change.clone(), item, limit, limit), Ok(Applied::PageFull)));
        assert_eq!(changes.bytes, limit);
        assert_eq!(changes.by_database[&change.database_id].value, change);
    }

    #[test]
    fn oversized_first_cell_change_is_alone_or_refused_at_its_keeper_position() {
        use proto::refusal::feed_item_position::{Cell, Position};

        let change = proto::PoolWatchChange {
            database_id: Bytes::from_static(&[5; 16]),
            feed_key: Bytes::from(vec![42; 256]),
            ..Default::default()
        };
        let item = Cell { database_id: change.database_id.clone(), head_version: 11, source_id: 7, source_sequence: 4 };
        let bytes = proto::PoolWatchPage { changes: vec![change.clone()], ..Default::default() }.encoded_len();
        let mut page = PageChanges::default();
        assert_eq!(page.push(change.clone(), item.clone(), bytes - 1, bytes), Ok(Applied::Consumed));
        assert_eq!(page.bytes, bytes);
        let following = proto::PoolWatchChange { database_id: change.database_id.clone(), ..Default::default() };
        assert_eq!(page.push(following, Cell { source_sequence: 5, ..item.clone() }, bytes - 1, bytes), Ok(Applied::PageFull));
        assert_eq!(page.by_database[&change.database_id].value, change);

        let mut empty = PageChanges::default();
        let Err(Reason::LimitExceeded(limit)) = empty.push(change, item.clone(), bytes - 2, bytes - 1)
            else { panic!("expected a definite page-byte refusal") };
        assert_eq!(limit.kind(), proto::refusal::LimitKind::PageBytes);
        assert_eq!(limit.limit, Some((bytes - 1) as u64));
        assert_eq!(limit.feed_item.and_then(|item| item.position), Some(Position::Cell(item)));
        assert!(empty.by_database.is_empty());
        assert!(empty.first.is_none());
    }
}

#[cfg(test)]
mod audience_tests {
    use super::super::{test_fixtures::{Fixture, query}, tests::feed_range_reader};
    use super::*;

    /// Both databases lie in the reader's coverage. Coverage names no tenant.
    #[tokio::test]
    async fn a_pool_feed_leaves_out_an_advance_of_a_database_whose_audience_does_not_admit_the_reader() {
        let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let fixture = Fixture::with_registers(rtdb_cell::maintenance::due_store::DueStore::new(store.clone()));
        let within = |ordinal: u128| (u128::from(b'a') << 120) | ordinal;
        let reader = feed_range_reader(&fixture, store).await;
        let ranges = [FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) }];
        let admitted = fixture.create("admitted", within(1)).await;
        let foreign = fixture.bind_with_birth_access("foreign", within(2), Some(rtdb_history::attachment::tenant_access::TenantAccess::Hidden)).await;
        fixture.born(foreign).await;

        let (node, watch) = (&fixture.heads, fixture.heads.pool_watch.as_ref().unwrap());
        let capability = reader.role_session().unwrap();
        let applied = async |database: uuid::Uuid, cursors: &DatabaseCursors| {
            let change = node.access.read_feed_head("pool", database).await.unwrap().unwrap();
            let mut changes = PageChanges::default();
            let reader = FeedReader { node, principal: &reader, capability, ranges: &ranges };
            assert_eq!(watch.apply_feed_change(&reader, &change, cursors, &mut changes).await.unwrap(), Applied::Consumed);
            changes.by_database.into_keys().collect::<Vec<_>>()
        };
        assert_eq!(applied(admitted.0, &DatabaseCursors::new()).await, [query(admitted).database_id]);
        let brought = database_cursors(vec![proto::PoolWatchDatabaseCursor { database_id: query(foreign).database_id, ..Default::default() }]);
        for cursors in [DatabaseCursors::new(), brought] {
            assert!(applied(foreign.0, &cursors).await.is_empty(), "a cursor that the request brings admits nobody");
        }
    }
}

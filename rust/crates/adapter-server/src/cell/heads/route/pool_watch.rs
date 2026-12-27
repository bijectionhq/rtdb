#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_watch_step;

use std::collections::{BTreeMap, HashMap};

use rtdb_log::physical::{
    BatchSeal, CheckpointEvidence, DbId, DbRef, EndCause, Head, HeadVersion, Lsn, PoolId,
    RootBasis, SegmentGenesis, Versioned,
};
use prost::Message;

use crate::cell::row_due::RowDueStatement;
use crate::protocol::change_feed::{MAX_GRPC_MESSAGE_BYTES, feed_item_bytes_refusal};
use crate::protocol::{decode::cell::PoolWatchSelection, seal_evidence::decode};
use rtdb_budget::memory::MemoryReservation;
use rtdb_pool_feed::{
    Claim, Continuity, FeedChange, FeedChangeKind, FeedEndKind, FeedHorizons, FeedPageEnd, FeedPollError, FeedPosition,
    HeadSweeps, PoolFeed, PoolFeedVerifier, ResetReason, SealStep, WatchTime,
};
use bijection_effects::{Monotonic, WallClock};
use rtdb_log::{feed_key::FeedInterval, scoped_head::HeadProjection};
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_trust::{
    capability::{AccessTarget, LabelCoverage},
    rights::Right,
    trust_roots::{AdmittedCapability, TrustRootFreshness},
};
use rtdb_value::key_range::KeyRange;

use super::{page_step::{Room, room}, reach_step::{PoolHeld, PoolReach, pool_reach}, told_step::{FeedFault, FeedTold, feed_told}};
use super::*;
use pool_watch_step::{Applied, ReplayEnd, TerminalFrame};

const PER_SOURCE: usize = 64;
const CHANGE_BYTES: usize = 4 * 1024 * 1024;
/// The most row dues one page carries.
const ROW_DUES_PER_PAGE: usize = 128;

/// The row dues one page lists, and the databases on it that hold more.
#[derive(Default)]
struct RowDues {
    events: Vec<proto::RowDueEvent>,
    clipped: Vec<Bytes>,
}

#[derive(Default)]
struct PageChanges {
    bytes: usize,
    first: Option<proto::refusal::feed_item_position::Cell>,
    by_database: BTreeMap<Bytes, EncodedChange>,
    /// The databases whose change on this page advanced their fired index.
    row_due: std::collections::BTreeSet<uuid::Uuid>,
    /// The databases of this page whose audience does not admit the reader. A later page asks again, because the attach of
    /// a fork gives it its audience.
    left_out: std::collections::BTreeSet<uuid::Uuid>,
}

impl PageChanges {
    fn counter_scopes(&self) -> impl Iterator<Item = &proto::ServingScope> {
        self.by_database.values().filter_map(|change| {
            pool_watch_step::counter_scope(change.value.committed.is_some(), change.value.scope.as_ref())
        })
    }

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

type DatabaseCursors = HashMap<Bytes, HeldCursor>;

fn database_cursors(cursors: Vec<proto::PoolWatchDatabaseCursor>) -> DatabaseCursors {
    cursors
        .into_iter()
        .map(|cursor| (cursor.database_id.clone(), HeldCursor { cursor, admitted: false, _memory: None }))
        .collect()
}

impl PageChanges {
    fn cursor<'a>(&'a self, prior: &'a DatabaseCursors, id: &[u8]) -> Option<&'a proto::PoolWatchDatabaseCursor> {
        self.by_database
            .get(id)
            .and_then(|change| change.value.cursor.as_ref())
            .or_else(|| prior.get(id).map(|held| &held.cursor))
    }

    fn push(
        &mut self, mut value: proto::PoolWatchChange, item: proto::refusal::feed_item_position::Cell,
        target: usize, transport_bytes: usize,
    ) -> Reply<Applied> {
        let previous = self.by_database.get(&value.database_id);
        let lifecycle_bytes = value.encoded_len();
        let new_lifecycle = std::mem::take(&mut value.lifecycle);
        let lifecycle_bytes = lifecycle_bytes - value.encoded_len();
        value.scope = value.scope.or_else(|| previous.and_then(|change| change.value.scope.clone()));
        let lifecycle_bytes = lifecycle_bytes + previous.map_or(0, |change| change.lifecycle_bytes);
        let len = value.encoded_len() + lifecycle_bytes;
        let field_bytes = 1 + prost::length_delimiter_len(len) + len;
        let bytes = self.bytes - previous.map_or(0, |change| change.field_bytes) + field_bytes;
        match room(self.first.is_none(), self.bytes, bytes, target, transport_bytes) {
            Room::Takes => { self.first.get_or_insert(item); }
            Room::Full => return Ok(Applied::PageFull),
            Room::TooLarge => return Err(cell_item_bytes_refusal(item, transport_bytes)),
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
    /// The check of the page's row dues, the only rows it names.
    closure: Cleared<()>,
    page: proto::PoolWatchPage,
    full: bool,
    position: FeedPosition,
    first: Option<proto::refusal::feed_item_position::Cell>,
}

/// One feed read whose every change is applied to the page: its `position` is never past an
/// undelivered change, so a reader resuming from it loses nothing.
struct AppliedPage {
    changes: PageChanges,
    /// The position the read started after. Absent for a replay, whose request names it.
    from: Option<FeedPosition>,
    position: FeedPosition,
    continuity: Continuity,
    end: FeedPageEnd,
    horizons: FeedHorizons,
}

enum FeedWindow<'a> {
    Live(Option<&'a FeedPosition>),
    Replay(rtdb_pool_feed::FeedReplay<'a>),
}

/// Whom changes are applied for, and within which intervals.
#[derive(Clone, Copy)]
struct FeedReader<'a> {
    node: &'a NodeHeads,
    principal: &'a Principal,
    capability: &'a AdmittedCapability,
    verifier: &'a PoolFeedVerifier,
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
    pub(super) roots: Arc<TrustRootFreshness>,
}

impl PoolWatch {
    pub fn new(
        pool: String,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        roots: Arc<TrustRootFreshness>,
    ) -> Self {
        Self { pool, monotonic, wall, roots }
    }

    pub(super) fn sign_row_due(&self, statement: RowDueStatement) -> Reply<Bytes> {
        let ticket = self.roots.attest(statement, self.wall.now()).map_err(|error| refusal(&error))?;
        Ok(Bytes::from(ticket.into_bytes()))
    }

    /// Mints the release of one directory page under the caller's `renewed` chain.
    pub(super) fn release_directory(
        &self, node: &NodeHeads, renewed: Renewed<'_>, page: DirectoryRead<'_>,
    ) -> Reply<AnswerRelease> {
        let capability = renewed.capability().ok_or_else(|| Reason::Unauthorized(Default::default()))?;
        let (sampled, now) = (self.monotonic.now(), self.wall.now());
        capability.authorize_directory_page(node.access.cell(), page, now)
            .and_then(|permit| permit.into_answer_release(sampled, now))
            .map_err(|error| refusal(&error))
    }

    fn release_feed(&self, node: &NodeHeads, renewed: Renewed<'_>, ranges: &[KeyRange]) -> Reply<AnswerRelease> {
        self.release_directory(node, renewed, DirectoryRead::Feed { pool: &self.pool, ranges })
    }

    pub(super) async fn position(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        request: DecodedFeedPosition,
    ) -> Reply<(proto::PoolWatchPosition, AnswerRelease)> {
        let target_ranges = key_ranges(&request.intervals)?;
        self.admit(node, principal, request.pool.as_str(), AccessTarget::Feed(&target_ranges))?;
        let feed = node
            .access
            .pool_feed(&self.pool)
            .ok_or(Reason::Unavailable(Empty {}))?;
        let feed_pos = feed.lookup(&request.intervals).await.map_err(feed_poll_refusal)?;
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
        let release = self.release_feed(node, node.renewed(principal).await?, &target_ranges)?;
        Ok((position, release))
    }

    fn admit(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        pool: &str,
        target: AccessTarget<'_>,
    ) -> Reply<AdmittedCapability> {
        let capability = principal.capability();
        let reads = capability.map(|capability| Ok(capability.rights_on(target, self.wall.now())?.contains(Right::Read)));
        self.require_reach(node, pool, capability, reads)?;
        capability.cloned().ok_or(Reason::Forbidden(Empty {}))
    }

    /// Refuses a read of `pool` that `capability` does not reach. `reads` says whether it holds Read on what is asked.
    pub(super) fn require_reach(
        &self, node: &NodeHeads, pool: &str, capability: Option<&AdmittedCapability>, reads: Option<Result<bool>>,
    ) -> Reply<()> {
        let held = capability.zip(reads.as_ref()).map(|(capability, reads)| self.held(node, capability, pool_watch_step::read_grant(reads)));
        match (pool_reach(in_pool(pool, self.pool.as_str()), held), reads) {
            (PoolReach::Served, _) => Ok(()),
            (PoolReach::NotThisPool, _) => Err(Reason::InvalidRequest(Default::default())),
            (PoolReach::Unjudged, Some(Err(error))) => Err(refusal(&error)),
            (PoolReach::Forbidden | PoolReach::Unjudged, _) => Err(Reason::Forbidden(Empty {})),
        }
    }

    fn held(&self, node: &NodeHeads, capability: &AdmittedCapability, reads: Option<bool>) -> PoolHeld {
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
    ) -> Reply<(Cleared<proto::PoolWatchPage>, AnswerRelease)> {
        // One poll reads no head, so it could only stay silent about a database asked for by id.
        if !request.follow.is_empty() { return Err(Reason::InvalidRequest(Default::default())); }
        let cursors = database_cursors(request.databases);
        let ranges = key_ranges(&request.feed.intervals)?;
        if !principal.is_capability() { return Err(Reason::Forbidden(Empty {})); }
        let read = self.poll_interval(node, principal, request.feed, None, &cursors, request.owner_counters).await?;
        let release = self.release_feed(node, node.renewed(principal).await?, &ranges)?;
        Ok((read.closure.over(read.page), release))
    }

    pub(in crate::cell::heads::route) async fn replay_heads(
        &self,
        node: &NodeHeads,
        principal: &Principal,
        request: DecodedPoolHeadReplay,
    ) -> Reply<(proto::PoolHeadReplayPage, AnswerRelease)> {
        let range = request.interval;
        let ranges = std::slice::from_ref(&range);
        let target_ranges = key_ranges(ranges)?;
        let capability = self.admit(node, principal, request.pool.as_str(), AccessTarget::Feed(&target_ranges))?;
        let cell = node.access.cell();
        if request.cell.as_str() != cell {
            return Err(Reason::Forbidden(Empty {}));
        }
        let feed = node
            .access
            .pool_feed(&self.pool)
            .ok_or(Reason::Unavailable(Empty {}))?;
        let verifier = node
            .access
            .feed_verifier(&self.pool).await
            .map_err(|error| refusal(&error))?
            .ok_or(Reason::Unavailable(Empty {}))?;
        let replay = rtdb_pool_feed::FeedReplay {
            after: &request.after_position,
            continuation: request.resume.as_ref(),
            through: &request.through_position,
        };
        let cursors = DatabaseCursors::new();
        let read = FeedRead {
            feed,
            reader: FeedReader { node, principal, capability: &capability, verifier: &verifier, ranges },
            database: None,
            cursors: &cursors,
        };
        let page = self.read_applied(&read, FeedWindow::Replay(replay)).await?;
        let gap = match &page.continuity {
            Continuity::Continuous => None,
            Continuity::Reset { reason: ResetReason::Gap { range: lost, .. } } => Some(lost),
        };
        let end = match pool_watch_step::replay_end(gap, page.end == FeedPageEnd::More) {
            Ok(end) => end,
            Err(lost) => {
                let lost = lost.interval.intersect(&range).ok_or_else(incomplete)?;
                return Err(Reason::PoolHeadReplayHistoryLoss(
                    proto::refusal::PoolHeadReplayHistoryLoss {
                        interval: Some(proto::FeedKeyInterval {
                            start: lost.start.into(),
                            end: lost.end.map(Into::into),
                        }),
                    },
                ));
            }
        };
        let encoded = Bytes::from(page.position.encode().map_err(|error| refusal(&error))?);
        let remainder = match end {
            ReplayEnd::Continue => proto::pool_head_replay_page::Remainder::Continuation(encoded.clone()),
            ReplayEnd::Complete => proto::pool_head_replay_page::Remainder::Complete(Empty {}),
        };
        let selection = proto::FeedKeyInterval { start: range.start.into(), end: range.end.map(Into::into) };
        let position = proto::PoolWatchPosition {
            cell: cell.into(),
            pool: self.pool.clone(),
            intervals: vec![selection.clone()],
            root_set_version: self.roots.versions().cell,
            feed_position: encoded,
        };
        let mut changes = page.changes;
        let wire_changes = std::mem::take(&mut changes.by_database).into_values().map(|c| c.value).collect();
        let shard_horizons = wire_horizons(&page.horizons, &HeadSweeps::new());
        let reply = proto::PoolHeadReplayPage {
            from: Some(request.after),
            through: Some(request.through),
            interval: Some(selection),
            changes: wire_changes,
            remainder: Some(remainder),
            shard_horizons,
            position: Some(position),
        };
        changes.check_transport(prost::encoding::message::encoded_len(1, &reply))?;
        let release = self.release_feed(node, node.renewed(principal).await?, &target_ranges)?;
        Ok((reply, release))
    }

    /// Reads one feed page from `start` and applies its changes. A page that fills before its
    /// last change is read again with a smaller limit, so the returned position never passes a
    /// change the page does not carry.
    async fn read_applied(&self, read: &FeedRead<'_>, window: FeedWindow<'_>) -> Reply<AppliedPage> {
        let sampled;
        let window = match window {
            FeedWindow::Live(start) if pool_feed::sample_tail(start.map(FeedPosition::is_empty)) => {
                sampled = read.feed.lookup(read.reader.ranges).await.map_err(feed_poll_refusal)?;
                if !pool_feed::retain_sample(sampled.is_empty()) {
                    return Ok(AppliedPage {
                        changes: PageChanges::default(), from: Some(sampled.clone()), position: sampled, continuity: Continuity::Continuous,
                        end: FeedPageEnd::CaughtUp, horizons: FeedHorizons::new(),
                    });
                }
                FeedWindow::Live(Some(&sampled))
            }
            opened => opened,
        };
        let from = match &window {
            FeedWindow::Live(start) => start.cloned(),
            FeedWindow::Replay(_) => None,
        };
        let mut limit = PER_SOURCE;
        loop {
            let page = match &window {
                FeedWindow::Live(start) => read.feed.read_page(read.reader.ranges, *start, limit).await,
                FeedWindow::Replay(replay) => read.feed.read_replay_page(read.reader.ranges, replay, limit).await,
            }.map_err(feed_poll_refusal)?;
            let mut changes = PageChanges::default();
            let mut full_at = None;
            for (index, change) in page.changes.iter().enumerate() {
                if read.database.is_some_and(|db| db != rtdb_log::log_address::database(&change.db)) {
                    continue;
                }
                match self
                    .apply_feed_change(&read.reader, change, None, read.cursors, &mut changes)
                    .await?
                {
                    Applied::Consumed => {}
                    Applied::AwaitingPredecessor => return Err(incomplete()),
                    Applied::PageFull => {
                        full_at = Some(index);
                        break;
                    }
                }
            }
            let Some(index) = full_at else {
                return Ok(AppliedPage {
                    changes,
                    from,
                    horizons: page.horizons,
                    position: page.position,
                    continuity: page.continuity,
                    end: page.end,
                });
            };
            debug_assert!(index > 0 && index < limit);
            limit = pool_watch_step::retry_limit(index, limit).ok_or_else(incomplete)?;
        }
    }

    fn poll_interval<'a>(
        &'a self,
        node: &'a NodeHeads,
        principal: &'a Principal,
        request: PoolWatchSelection,
        database: Option<uuid::Uuid>,
        cursors: &'a DatabaseCursors, owner_counters: bool,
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
            if database.is_none() {
                row_deadlines::admit_deadline_disclosure(&capability)?;
            }
            let feed = node
                .access
                .pool_feed(&self.pool)
                .ok_or(Reason::Unavailable(Empty {}))?;
            let verifier = node
                .access
                .feed_verifier(&self.pool).await
                .map_err(|error| refusal(&error))?
                .ok_or(Reason::Unavailable(Empty {}))?;
            let prior_pos = request_position(node.access.cell(), &request)?;
            let read = FeedRead {
                feed,
                reader: FeedReader { node, principal, capability: &capability, verifier: &verifier, ranges },
                database,
                cursors,
            };
            let applied = self.read_applied(&read, FeedWindow::Live(prior_pos)).await?;
            if let Continuity::Reset { .. } = applied.continuity {
                return Err(expired());
            }
            let full = applied.end == FeedPageEnd::More;
            let mut changes = applied.changes;
            let encoded = applied.position.encode().map_err(|error| refusal(&error))?;
            let position = proto::PoolWatchPosition {
                cell: node.access.cell().into(),
                pool: self.pool.clone(),
                intervals: request.intervals.into_iter().map(subscription::store_interval).collect(),
                root_set_version: self.roots.versions().cell,
                feed_position: encoded.into(),
            };
            let (row_dues, closure) = if database.is_none() {
                self.row_dues(node, principal, &changes).await?
            } else {
                Cleared::unerasable(RowDues::default(), NoErasable::Directory)
            }.split();
            let owner_counters_asked = owner_counters;
            let owner_counters = if owner_counters {
                Some(owner_counters::watch_wakes(node, principal, &self.pool, changes.counter_scopes()).await)
            } else {
                None
            };
            capability.check(self.wall.now()).map_err(|error| refusal(&error))?;
            let wire_changes = std::mem::take(&mut changes.by_database).into_values().map(|change| change.value).collect();
            let mut page = proto::PoolWatchPage {
                changes: wire_changes,
                position: Some(position),
                pool_lifecycle: Vec::new(),
                row_dues: row_dues.events,
                clipped_row_due_databases: row_dues.clipped,
                not_covered: Vec::new(),
                owner_counters,
                // One poll reads no head of its own, so it has nothing to hold an owner's completeness against.
                shard_horizons: wire_horizons(&applied.horizons, &HeadSweeps::new()),
                from_feed_position: position_bytes(applied.from.as_ref())?,
                seal: Bytes::new(),
                listed: None,
            }.counted();
            // One database's part is read for a subscription, whose events carry their own evidence.
            if database.is_none() {
                self.state_page(node, &capability, &mut page, owner_counters_asked)?;
            }
            changes.check_transport(prost::encoding::message::encoded_len(1, &page))?;
            Ok(ReadPage { page, closure, full, position: applied.position, first: changes.first })
        })
    }

    /// Has the pool signer state `page` for the intervals its position names, which are the registered ones.
    fn state_page(
        &self, node: &NodeHeads, capability: &AdmittedCapability, page: &mut proto::PoolWatchPage, owner_counters: bool,
    ) -> Reply<()> {
        use rtdb_adapter_api::evidence::answer::{Origin, seal_pool_page};
        let Some(signer) = capability.stating_signer().map_err(|error| refusal(&error))? else { return Ok(()) };
        let registered = page.position.as_ref().map(|position| position.intervals.clone()).unwrap_or_default();
        let origin = Origin { cell: node.access.cell(), pool: &self.pool };
        seal_pool_page(page, &registered, owner_counters, origin, &signer).map_err(|error| refusal(&error))
    }

    /// Applies one head change to its database's cursor and to the page.
    /// `quorum` is the end of `change`'s batch when this node itself read from a keeper quorum that it is committed.
    /// Otherwise the position is the one the writer's seal says is committed.
    ///
    /// Coverage names no tenant, so an advance of a database whose audience does not admit the reader is left out: it would
    /// tell that the database exists and when it is written, which the head answers and a subscription refuse. The audience
    /// is asked where they ask it ([`Self::member_birth_key`]), once per database and feed while it admits. A dropped
    /// database keeps its birth record as long as its drop record is retained, so its end is still told.
    async fn apply_feed_change(
        &self,
        reader: &FeedReader<'_>,
        change: &FeedChange,
        quorum: Option<Lsn>,
        cursors: &DatabaseCursors,
        changes: &mut PageChanges,
    ) -> Reply<Applied> {
        let FeedReader { node, principal, capability, verifier, ranges } = *reader;
        if !ranges.iter().any(|range| range.contains(&change.feed_key)) {
            return Ok(Applied::Consumed);
        }
        let now = self.wall.now();
        let db_id = change.db.db.0.to_be_bytes();
        let target = AccessTarget::FeedOf { id: db_id, birth_key: &change.feed_key };
        if !capability
            .rights_on(target, now)
            .map_err(|error| refusal(&error))?
            .contains(Right::Read)
        {
            return Err(Reason::Forbidden(Empty {}));
        }

        let id = Bytes::copy_from_slice(&db_id);
        let database = uuid::Uuid::from_bytes(db_id);
        if changes.left_out.contains(&database) {
            return Ok(Applied::Consumed);
        }
        if pool_watch_step::needs_audience(cursors.get(&id).map(|held| held.admitted), changes.by_database.contains_key(&id))
            && self.member_birth_key(node, principal, database).await.map_err(|error| refusal(&error))?.is_none()
        {
            changes.left_out.insert(database);
            return Ok(Applied::Consumed);
        }
        let mut state = changes
            .cursor(cursors, &id)
            .cloned()
            .unwrap_or_else(|| proto::PoolWatchDatabaseCursor {
                database_id: id.clone(),
                ..Default::default()
            });

        let Some(head) = advance_cursor(verifier, change, quorum, &id, &mut state).await? else {
            return Ok(Applied::AwaitingPredecessor);
        };

        let mut line = None;
        let detail = if let Some(birth_bytes) = &change.birth {
            let birth = rtdb_log::sealed_frame::SealedBirth::decode(birth_bytes).map_err(|_| incomplete())?;
            if !pool_watch_step::accepts_birth(
                birth.witness.genesis.db.same_database(&change.db),
                birth.witness.genesis.feed_key.as_bytes() == change.feed_key.as_ref(),
            ) {
                return Err(incomplete());
            }
            line = Some(birth.version_line(node.frame_facts()).map_err(|_| incomplete())?);
            if birth.is_forked() {
                let birth = crate::protocol::seal_evidence::fork_birth(&birth).map_err(|_| incomplete())?;
                Some(proto::pool_watch_lifecycle::Detail::Forked(birth))
            } else {
                None
            }
        } else {
            None
        };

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
                replay_segment_id: None,
            },
            proto::refusal::feed_item_position::Cell {
                database_id: Bytes::copy_from_slice(&db_id),
                head_version: change.head_version,
                source_id: change.source_id,
                source_sequence: change.source_seq,
            },
            CHANGE_BYTES,
            MAX_GRPC_MESSAGE_BYTES,
        )?;
        if pool_watch_step::notify_due(applied, matches!(change.kind, FeedChangeKind::RowDue { .. })) {
            changes.row_due.insert(database);
        }
        Ok(applied)
    }

    /// The row dues of a page: the fired, unclaimed row deadlines of each database whose change on it advanced its fired
    /// index, read from the pool's fired index by database, verified against the database's head and judged once per
    /// database for the page ([`HeadAccess::clear_deadlines`]), at most [`ROW_DUES_PER_PAGE`]. The page admitted each of
    /// those changes under the capability's read of that database's feed. The feed position passes the change either way,
    /// so the page names each database whose dues it does not list in full, one it could not
    /// judge or that lay past its bound of forks included.
    async fn row_dues(&self, node: &NodeHeads, principal: &Principal, changes: &PageChanges) -> Reply<Cleared<RowDues>> {
        let mut clipped = std::collections::BTreeSet::new();
        let mut fired = Vec::new();
        let mut silent = rtdb_cell::head_access::SILENT_DATABASES;
        for &db in &changes.row_due {
            let db = rtdb_cell::head_access::Db(db);
            // Nothing answers. The page names the others unread, and does not wait for each of them.
            let Some(left) = pool_watch_step::due_limit(silent, fired.len(), ROW_DUES_PER_PAGE) else {
                clipped.insert(db);
                continue;
            };
            let read = node.access.fired_row_deadlines_of(&self.pool, db, left).await.map_err(|error| refusal(&error))?;
            if read.clipped { clipped.insert(db); }
            silent = pool_watch_step::silence_left(silent, read.silent, rtdb_cell::head_access::SILENT_DATABASES);
            fired.extend(read.dues);
        }
        let names = |clipped: std::collections::BTreeSet<rtdb_cell::head_access::Db>| {
            clipped.into_iter().map(|db| Bytes::copy_from_slice(db.0.as_bytes())).collect()
        };
        if fired.is_empty() {
            return Ok(Cleared::unerasable(RowDues { events: Vec::new(), clipped: names(clipped) }, NoErasable::Directory));
        }
        let (standing, closure) = node.clear_deadlines(&self.pool, fired, |_| true).await?.split();
        clipped.extend(standing.unjudged);
        clipped.extend(standing.beyond);
        let events = standing.deadlines.into_iter()
            .map(|(due, _, lineage)| self.wire_row_due(node, principal, due, lineage)).collect::<Reply<_>>()?;
        Ok(closure.over(RowDues { events, clipped: names(clipped) }))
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
        FeedChangeKind::Hot { .. } => Kind::Woken,
        FeedChangeKind::Cold { .. } | FeedChangeKind::Quarantined => Kind::Parked,
        FeedChangeKind::Suspended => Kind::Suspended,
        FeedChangeKind::Resuming => Kind::Resumed,
        FeedChangeKind::RowDue { .. } => Kind::Unspecified,
        FeedChangeKind::Ended(end) => ended_kind(*end),
    };
    pool_watch_step::lifecycle(forked, ordinary, Kind::Forked)
}

fn ended_kind(end: FeedEndKind) -> proto::pool_watch_lifecycle::Kind {
    use proto::pool_watch_lifecycle::Kind;
    match end {
        FeedEndKind::Lost => Kind::Lost,
        FeedEndKind::Dropped => Kind::Dropped,
        FeedEndKind::Continued => Kind::Continued,
        FeedEndKind::Split => Kind::Split,
    }
}

pub(super) fn wire_head(
    observed: &HeadProjection, db: &DbRef, id: &Bytes,
) -> Reply<proto::PoolWatchHead> {
    use proto::{
        pool_watch_ended::{Cause, Destination, Loss, Split, Terminal, split},
        pool_watch_head::Head as WireHead,
    };
    let genesis_only = |genesis| seal_evidence(genesis, None, proto::SealKind::Covering);
    let at = observed.head.value.recorded().0;
    let head = match &observed.head.value {
        Head::Hot { genesis, .. } => WireHead::Awake(proto::AwakeHead { sealed: Some(genesis_only(genesis)) }),
        Head::Cold(rtdb_log::physical::ColdImage {
            cut: rtdb_log::physical::Cut { through, chain, last_masking },
            root,
            basis,
        }) => {
            let evidence = basis
                .checkpoint()
                .filter(|checkpoint| pool_watch_step::checkpoint_at(
                    matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. }),
                    checkpoint.through.0, through.0, checkpoint.chain == *chain,
                ))
                .map(|checkpoint| proto::parked_head::Evidence::FenceBacked(proto::FenceBacked {
                    writer_epoch: observed.writer_epoch.0,
                    checkpoint: checkpoint.bytes().into(),
                }));
            WireHead::Parked(proto::ParkedHead {
                through: at,
                chain: Bytes::copy_from_slice(chain),
                root: root.clone(),
                basis: basis_bytes(basis),
                last_masking: Some(last_masking.0),
                evidence,
            })
        }
        Head::End { root, chain, basis, cause, last_masking, .. } => {
            let destination = |(pool, id): &(rtdb_log::physical::PoolId, rtdb_log::physical::DbId)| Destination {
                pool: pool.name.as_str().into(),
                database_id: Bytes::copy_from_slice(&id.0.to_be_bytes()),
            };
            let cause = match cause {
                EndCause::Lost { successor } => Cause::Lost(Loss {
                    successor: successor.as_ref().map(destination),
                }),
                EndCause::Terminal { last, held, .. } => Cause::Terminal(Terminal {
                    last_segment: match pool_watch_step::terminal_form(last.as_deref(), held.as_deref()) {
                        TerminalFrame::Exact(genesis, batch) => Some(seal_evidence(genesis, Some(batch), proto::SealKind::Exact)),
                        TerminalFrame::Covering(genesis) => Some(genesis_only(genesis)),
                        TerminalFrame::Absent => None,
                        TerminalFrame::Orphan => return Err(incomplete()),
                    },
                }),
                EndCause::Split { successors } => Cause::Split(Split {
                    successors: successors
                        .iter()
                        .map(|(db, digest)| split::Successor {
                            pool: db.pool.name.as_str().into(),
                            child: Some(proto::SplitChild {
                                database_id: Bytes::copy_from_slice(&db.db.0.to_be_bytes()),
                                filter_digest: Bytes::copy_from_slice(digest),
                            }),
                        })
                        .collect(),
                }),
            };
            WireHead::Ended(proto::PoolWatchEnded {
                root: root.clone(),
                chain: Bytes::copy_from_slice(chain),
                basis: basis_bytes(basis),
                last_masking: Some(last_masking.0),
                cause: Some(cause),
            })
        }
    };
    Ok(proto::PoolWatchHead {
        version: observed.head.version.0,
        head: Some(head),
        scope: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: id.clone(), writer_epoch: observed.writer_epoch.0 },
            db.pool.name.as_str(),
            db.cell.as_str(),
        )),
        cut: Some(proto::Cut { database_id: id.clone(), position: Some(at), time_micros: observed.cut.time_micros }),
        frame_digest: observed.cut.frame_digest.map(|digest| Bytes::copy_from_slice(&digest)),
    })
}

/// Authenticates a head and its seal against the private copy of this page's cursor.
/// A predecessor gap discards that copy before it can enter the page.
async fn advance_cursor(
    verifier: &PoolFeedVerifier,
    change: &FeedChange,
    quorum: Option<Lsn>,
    id: &Bytes,
    state: &mut proto::PoolWatchDatabaseCursor,
) -> Reply<Option<proto::PoolWatchHead>> {
    let observed = HeadProjection::from_parts(
        Versioned {
            pool: change.db.pool.clone(),
            value: change.head.clone(),
            version: HeadVersion(change.head_version),
            annex: Bytes::new(),
        },
        rtdb_value::coord::WriterEpoch(change.head_version),
        HeadVersion(change.head_version),
        Default::default(),
    );
    verifier.verify_head(&change.db, &observed).map_err(unverified)?;
    if matches!(&observed.head.value, Head::Hot { genesis, .. } if genesis.feed_key.as_bytes() != change.feed_key.as_ref()) {
        return Err(incomplete());
    }
    let head = wire_head(&observed, &change.db, id)?;
    if pool_watch_step::head_advances(state.head.as_ref().map(|before| before.version), head.version) {
        let lost = matches!(change.kind, FeedChangeKind::Ended(FeedEndKind::Lost));
        if !links_head(verifier, &change.db, state, &observed, lost, &head)? {
            return Ok(None);
        }
        let prior = state.committed.as_ref().and_then(|cut| cut.position.map(|at| (at, cut.time_micros)));
        let mut cut = head.cut.clone().ok_or_else(incomplete)?;
        let at = cut.position.ok_or_else(incomplete)?;
        if let pool_watch_step::HeadCut::Replace(time) = pool_watch_step::head_cut(prior, at, cut.time_micros, lost) {
            cut.time_micros = time;
            state.committed = Some(cut);
        }
        if lost { state.last = None; }
        state.head = Some(head.clone());
    }

    if let Some((genesis, seal)) = &change.seal {
        let advance = match seal_step(verifier, state, &change.feed_key, genesis, seal).await? {
            SealStep::Wait => return Ok(None),
            SealStep::Advance => true,
            SealStep::Duplicate => false,
        };
        let prior = state.committed.as_ref().and_then(|cut| cut.position);
        if let Some(at) = pool_watch_step::seal_cut(
            advance, quorum.map(|point| point.0), seal.commit.0, seal.last.0, genesis.base.0, prior,
        ) {
            let before = state.committed.as_ref().map(proto::Cut::told).transpose().map_err(|_| incomplete())?;
            let time_micros = match verifier
                .time_at(genesis, Lsn(before.map_or(0, |cut| cut.position)), Lsn(at))
                .await
                .map_err(|error| refusal(&error))?
            {
                WatchTime::Batch(time) => Some(time),
                WatchTime::NoBatch => before.and_then(|cut| cut.time_micros),
                WatchTime::Missing => None,
            };
            state.committed = Some(proto::Cut { database_id: id.clone(), position: Some(at), time_micros });
        }
        if advance {
            state.last = Some(seal_evidence(genesis, Some(seal), proto::SealKind::Covering));
        }
    }
    Ok(Some(head))
}

fn links_head(
    verifier: &PoolFeedVerifier,
    db: &DbRef,
    state: &proto::PoolWatchDatabaseCursor,
    observed: &HeadProjection,
    is_lost: bool,
    head: &proto::PoolWatchHead,
) -> Reply<bool> {
    if !pool_watch_step::head_advances(state.head.as_ref().map(|before| before.version), head.version) {
        return Err(incomplete());
    }
    let previous = cursor_head(verifier, db, state)?;
    let last = last_seal(verifier, db, state)?;
    verifier
        .links_head(previous, last, &observed.head.value, is_lost)
        .map_err(|_| incomplete())
}

pub(super) async fn seal_step(
    verifier: &PoolFeedVerifier,
    state: &proto::PoolWatchDatabaseCursor,
    feed_key: &[u8],
    genesis: &Arc<SegmentGenesis>,
    seal: &BatchSeal,
) -> Reply<SealStep> {
    let prior = last_seal(verifier, &genesis.db, state)?;
    let current = cursor_head(verifier, &genesis.db, state)?;
    verifier
        .check_seal_step(current, prior, feed_key, genesis, seal)
        .await
        .map_err(|error| match pool_watch_step::seal_failure(
            matches!(&error, rtdb_log::physical::Refusal::Corrupted),
            matches!(&error, rtdb_log::physical::Refusal::Equivocated { .. }),
        ) {
            pool_watch_step::EvidenceFailure::Incomplete => incomplete(),
            pool_watch_step::EvidenceFailure::Forward => refusal(&rtdb_log::log_error(error)),
        })
}

fn destination_name(name: &str) -> Reply<rtdb_log::physical::PoolName> {
    rtdb_log::log_address::data_pool(name).ok_or_else(incomplete)
}

pub(super) fn cursor_head(
    verifier: &PoolFeedVerifier,
    db: &DbRef,
    state: &proto::PoolWatchDatabaseCursor,
) -> Reply<Option<Head>> {
    use proto::{pool_watch_ended::Cause, pool_watch_head::Head as WireHead};
    let Some(last) = &state.head else { return Ok(None) };
    let scope = last.scope.as_ref().ok_or_else(incomplete)?;
    let coordinates = scope.r#ref.as_ref().ok_or_else(incomplete)?;
    let cut = last.cut.as_ref().ok_or_else(incomplete)?.told().map_err(|_| incomplete())?;
    let id = db.db.0.to_be_bytes();
    if !pool_watch_step::cursor_scope(
        scope.cell == db.cell.as_str(), scope.pool == db.pool.name.as_str(),
        coordinates.database_id.as_ref() == id, cut.database == id,
        coordinates.writer_epoch, last.version,
    ) {
        return Err(incomplete());
    }
    let at = Lsn(cut.position);
    let inline_genesis = |evidence: &proto::SealEvidence| {
        let (genesis, seal) = decode(evidence, None).map_err(|_| incomplete())?;
        if seal.is_some() || &genesis.db != db { return Err(incomplete()); }
        verifier.verify_genesis(&genesis).map_err(unverified)?;
        Ok(genesis)
    };
    let value = match last.head.as_ref().ok_or_else(incomplete)? {
        WireHead::Awake(awake) => Head::hot(inline_genesis(awake.sealed.as_ref().ok_or_else(incomplete)?)?),
        WireHead::Parked(parked) if parked.through == at.0 => Head::Cold(rtdb_log::physical::ColdImage {
            root: parked.root.clone(),
            cut: rtdb_log::physical::Cut {
                through: at,
                chain: parked.chain.as_ref().try_into().map_err(|_| incomplete())?,
                last_masking: Lsn(parked.last_masking.ok_or_else(incomplete)?),
            },
            basis: RootBasis::decode(&parked.basis).ok_or_else(incomplete)?,
        }),
        WireHead::Ended(ended) => {
            let destination = |dest: &proto::pool_watch_ended::Destination| -> Reply<(PoolId, DbId)> {
                let pool = PoolId::new(db.pool.domain.clone(), destination_name(&dest.pool)?);
                let id = u128_of(&dest.database_id).map(DbId).ok_or_else(incomplete)?;
                Ok((pool, id))
            };
            let cause = match ended.cause.as_ref().ok_or_else(incomplete)? {
                Cause::Moved(_) => return Err(incomplete()),
                Cause::Lost(loss) => EndCause::Lost {
                    successor: loss.successor.as_ref().map(destination).transpose()?,
                },
                Cause::Terminal(terminal) => {
                    let (last, held) = match &terminal.last_segment {
                        None => (None, None),
                        Some(evidence) => {
                            let exact = match proto::SealKind::try_from(evidence.kind).map_err(|_| incomplete())? {
                                proto::SealKind::Exact => true,
                                proto::SealKind::Covering => false,
                            };
                            let (genesis, seal) = decode(evidence, None).map_err(|_| incomplete())?;
                            let (genesis, held) = pool_watch_step::open_terminal(exact, genesis, seal)
                                .ok_or_else(incomplete)?;
                            if &genesis.db != db { return Err(incomplete()); }
                            verifier.verify_genesis(&genesis).map_err(unverified)?;
                            (Some(Box::new(genesis)), held.map(Box::new))
                        }
                    };
                    EndCause::Terminal { last, held, memo: Bytes::new() }
                }
                Cause::Split(split) => {
                    if !pool_watch_step::split_extent(split.successors.len(), rtdb_log::physical::MAX_SPLIT_SUCCESSORS) {
                        return Err(incomplete());
                    }
                    let successors: Vec<(DbRef, [u8; 32])> = split
                        .successors
                        .iter()
                        .map(|successor| {
                            let child = successor.child.as_ref().ok_or_else(incomplete)?;
                            let id = u128_of(&child.database_id).map(DbId).ok_or_else(incomplete)?;
                            let pool = PoolId::new(db.pool.domain.clone(), destination_name(&successor.pool)?);
                            let digest = child.filter_digest.as_ref().try_into().map_err(|_| incomplete())?;
                            Ok((DbRef { cell: db.cell.clone(), pool, db: id }, digest))
                        })
                        .collect::<Reply<Vec<_>>>()?;
                    let distinct = successors.iter().map(|(child, _)| child.db.0)
                        .collect::<std::collections::BTreeSet<_>>().len();
                    if !pool_watch_step::split_children(
                        successors.iter().any(|(child, _)| child.same_database(db)), distinct, successors.len(),
                    ) {
                        return Err(incomplete());
                    }
                    EndCause::Split { successors }
                }
            };
            Head::End {
                end: at,
                chain: ended.chain.as_ref().try_into().map_err(|_| incomplete())?,
                root: ended.root.clone(),
                cause,
                basis: RootBasis::decode(&ended.basis).ok_or_else(incomplete)?,
                last_masking: Lsn(ended.last_masking.ok_or_else(incomplete)?),
            }
        }
        _ => return Err(incomplete()),
    };
    let version = HeadVersion(last.version);
    let head = HeadProjection::from_parts(
        Versioned { value, version, pool: db.pool.clone(), annex: Bytes::new() },
        rtdb_value::coord::WriterEpoch(coordinates.writer_epoch),
        version,
        Default::default(),
    );
    if head.head.value.recorded() != at { return Err(incomplete()); }
    verifier.verify_head(db, &head).map_err(unverified)?;
    Ok(Some(head.head.value))
}

fn last_seal(
    verifier: &PoolFeedVerifier,
    db: &DbRef,
    state: &proto::PoolWatchDatabaseCursor,
) -> Reply<Option<VerifiedSeal>> {
    state
        .last
        .as_ref()
        .map(|evidence| {
            let (genesis, seal) = decode(evidence, None).map_err(|_| incomplete())?;
            let seal = seal.ok_or_else(incomplete)?;
            if &genesis.db != db { return Err(incomplete()); }
            verifier.verify_genesis(&genesis).map_err(unverified)?;
            VerifiedSeal::verify(&genesis, &seal).map_err(|_| incomplete())
        })
        .transpose()
}

/// The ranges of a page, each with what `sweeps` lets the page claim of it. The only place that claims completeness.
fn wire_horizons(horizons: &FeedHorizons, sweeps: &HeadSweeps) -> Vec<proto::PoolFeedShardHorizon> {
    horizons.iter().map(|(range, word)| (range, sweeps.claim(word))).map(|(range, claim)| proto::PoolFeedShardHorizon {
        interval: Some(proto::FeedKeyInterval {
            start: range.interval.start.clone().into(),
            end: range.interval.end.clone().map(Into::into),
        }),
        birth_view: range.birth_view,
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
    if !pool_watch_step::resume_allowed(same_cell, covered) {
        return Err(Reason::InvalidRequest(Default::default()));
    }
    Ok(prior.cursor.as_ref())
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

fn u128_of(bytes: &[u8]) -> Option<u128> {
    pool_watch_step::database_bytes(bytes).map(u128::from_be_bytes)
}

/// A head or segment that does not verify leaves the page incomplete. One of another replication policy is told
/// as that: it is no damage, and a client that starts again would meet it again.
fn unverified(refused: rtdb_log::physical::Refusal) -> Reason {
    match pool_watch_step::genesis_failure(matches!(&refused, rtdb_log::physical::Refusal::OtherReplication { .. })) {
        pool_watch_step::EvidenceFailure::Forward => refusal(&rtdb_log::log_error(refused)),
        pool_watch_step::EvidenceFailure::Incomplete => incomplete(),
    }
}

fn incomplete() -> Reason {
    Reason::IncompleteHistory(Empty {})
}

fn expired() -> Reason {
    Reason::CursorExpired(proto::refusal::CursorExpired::default())
}

fn keeper_fault(refused: &rtdb_log::physical::Refusal) -> FeedFault {
    match refused {
        rtdb_log::physical::Refusal::Corrupted => FeedFault::Corrupted,
        rtdb_log::physical::Refusal::Malformed => FeedFault::Malformed,
        rtdb_log::physical::Refusal::NotInScope => FeedFault::NotInScope,
        _ => FeedFault::Keeper,
    }
}

fn feed_poll_refusal(error: FeedPollError) -> Reason {
    let (fault, refused) = match error {
        FeedPollError::InvalidReplaySpan => (FeedFault::Span, None),
        FeedPollError::MalformedFrame { .. } => (FeedFault::Corrupted, None),
        FeedPollError::KeeperRefused(refused) => (keeper_fault(&refused), Some(refused)),
    };
    feed_reason(fault).unwrap_or_else(|| refused.map_or(Reason::Unavailable(Empty {}), |refused| refusal(&rtdb_log::log_error(refused))))
}

/// What the caller of a feed is told of `fault`. `None` tells it the error of the keepers.
fn feed_reason(fault: FeedFault) -> Option<Reason> {
    Some(match feed_told(fault) {
        FeedTold::InvalidRequest => Reason::InvalidRequest(Default::default()),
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
    fn cursor_destinations_require_a_data_pool() {
        for name in [rtdb_identity::CONTROL_POOL, rtdb_identity::INGRESS_POOL, rtdb_identity::KEEPERS_POOL] {
            assert!(destination_name(name).is_err());
        }
        assert_eq!(destination_name("orders").unwrap().as_str(), "orders");
    }

    #[test]
    fn keeper_scope_denials_use_the_existing_forbidden_refusal() {
        let scope = logkeeper_contract::Refusal::NotInScope;
        assert!(matches!(
            feed_poll_refusal(FeedPollError::KeeperRefused(scope)),
            Reason::Forbidden(_),
        ));
    }

    #[test]
    fn a_corrupt_keeper_reply_is_incomplete_history() {
        assert_eq!(
            feed_poll_refusal(FeedPollError::KeeperRefused(logkeeper_contract::Refusal::Corrupted)),
            incomplete(),
        );
    }

    #[test]
    fn a_malformed_keeper_request_is_an_internal_refusal() {
        let error = FeedPollError::KeeperRefused(logkeeper_contract::Refusal::Malformed);
        assert_eq!(feed_poll_refusal(error), Reason::Internal(Empty {}));
    }

    #[test]
    fn an_end_is_told_by_its_kind_and_carries_no_detail() {
        use proto::pool_watch_lifecycle::Kind;
        for (end, kind) in [
            (FeedEndKind::Continued, Kind::Continued),
            (FeedEndKind::Dropped, Kind::Dropped),
            (FeedEndKind::Split, Kind::Split),
            (FeedEndKind::Lost, Kind::Lost),
        ] {
            let event = wire_event(&FeedChangeKind::Ended(end), proto::PoolWatchHead::default(), None);
            let sent = proto::PoolWatchLifecycle::decode(event.encode_to_vec().as_slice()).unwrap();
            assert_eq!((sent.kind(), sent.detail), (kind, None));
        }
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
    use super::super::{test_fixtures::{Fixture, address, empty_root, query}, tests::feed_range_reader};
    use super::*;

    /// Both databases lie in the reader's coverage. Coverage names no tenant.
    #[tokio::test]
    async fn a_pool_feed_leaves_out_an_advance_of_a_database_whose_audience_does_not_admit_the_reader() {
        let store = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let fixture = Fixture::with_registers(rtdb_cell_due::due_store::DueStore::new(store.clone()));
        let within = |ordinal: u128| (u128::from(b'a') << 120) | ordinal;
        let reader = feed_range_reader(&fixture, store).await;
        let ranges = [FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) }];
        let admitted = fixture.create("admitted", within(1)).await;
        let foreign = fixture.bind_with_birth_access("foreign", within(2), Some(rtdb_database::attached::TenantAccess::Hidden)).await;
        fixture.log.birth(&address(foreign), logkeeper_contract::Birth::empty(address(foreign).db, empty_root())).await.unwrap();

        let (node, watch) = (&fixture.heads, fixture.heads.pool_watch.as_ref().unwrap());
        let capability = reader.capability().unwrap();
        let verifier = node.access.feed_verifier("pool").await.unwrap().unwrap();
        let applied = async |database: uuid::Uuid, cursors: &DatabaseCursors| {
            let change = node.access.read_feed_head("pool", database).await.unwrap().unwrap();
            let mut changes = PageChanges::default();
            let reader = FeedReader { node, principal: &reader, capability, verifier: &verifier, ranges: &ranges };
            assert_eq!(watch.apply_feed_change(&reader, &change, None, cursors, &mut changes).await.unwrap(), Applied::Consumed);
            changes.by_database.into_keys().collect::<Vec<_>>()
        };
        assert_eq!(applied(admitted.0, &DatabaseCursors::new()).await, [query(admitted).database_id]);
        let brought = database_cursors(vec![proto::PoolWatchDatabaseCursor { database_id: query(foreign).database_id, ..Default::default() }]);
        for cursors in [DatabaseCursors::new(), brought] {
            assert!(applied(foreign.0, &cursors).await.is_empty(), "a cursor that the request brings admits nobody");
        }
    }
}

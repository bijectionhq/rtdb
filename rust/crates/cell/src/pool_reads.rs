//! A pool member's reads of databases it may not write (Passive Object).
//!
//! A node and a follower serve a bounded pool read alike: the name resolves through the pool's `name/` binding,
//! or is the database's id, the tenant's provisioned access admits the caller, and the read is served from a followed handle ([`Followers`]) whose
//! replica folds the database's log. A [`ReplicaRead`] carries the caller's bound or the writer's certified cut.
//! The reader's scope check reads the standing of the database and its log ([`open_pool_follower`]), so a process that seats
//! no writer serves the same reads under the same checks.

use rtdb_cell_registers::pool_logs::{PoolLogs, ScopedLog};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_trust::acl::{AccessTarget, Coverage};
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::DatabaseOpener;
use std::sync::Arc;

use rtdb_database::DatabaseHandle;
use rtdb_history::attachment::read_bound::ReplicaRead;
use crate::cut_views::CutViews;
use crate::followers::{Followers, StandingScope, open_pool_follower};
use crate::pool_ceiling::covers_pool;
use rtdb_adapter_feeds::read_capture::{CapturedHead, UnopenedHead};
use rtdb_cell_membership::membership::{HomeWriter, Membership};
use rtdb_history::attachment::access::AttachmentAccess;
use rtdb_cell_records::gone_answer::{GoneAnswer, HeadSeen, gone_answer};
use rtdb_cell_registers::records::{ControlRecords, NamePlace, NameRecord, RouteRecord, under_way};
use crate::observed::Observed;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parked_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod still_head;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_reads_step;
use pool_reads_step as step;
use reach_step::{Placed, may_hear, serves_here};
use still_head::still_head;

/// What a pool member's reads are built over.
pub struct PoolReadsParts {
    pub cell: Cell,
    pub records: ControlRecords,
    /// The pool's one cut-view opener: its pool, its log, whose databases the reads follow, and the opener of their
    /// read-only seats. A family member's one-off read opens a view through it.
    pub views: CutViews,
    /// How many databases the member follows at once.
    pub max_followed: usize,
}

pub struct PoolReads {
    cell: Cell,
    pool: Pool,
    records: ControlRecords,
    log: ScopedLog,
    opener: DatabaseOpener,
    views: CutViews,
    /// Each replica with the writer epoch that it opened under.
    followers: Followers<u64>,
}

impl PoolReads {
    pub fn new(parts: PoolReadsParts) -> Self {
        let PoolReadsParts { cell, records, views, max_followed } = parts;
        let (pool, log, opener) = (views.pool().clone(), views.log().clone(), views.opener().clone());
        Self { cell, pool, records, log, opener, views, followers: Followers::new(max_followed) }
    }

    pub fn pool(&self) -> &Pool { &self.pool }

    /// The database that `name` serves in this pool, if `user` may reach it, by the rule of [`Self::addressed`] and then
    /// [`Self::attachment_access`], which is closed for a database that this pool does not serve. A caller who may reach the
    /// database is told where it went, or to ask again. Anybody else is told what an unknown name is told.
    pub async fn admit(
        &self, name: &str, user: Option<rtdb_domain::tenant::TenantMember<'_>>,
        capability: Option<&rtdb_trust::session::DatabaseSession>,
    ) -> Result<(DatabaseId, AttachmentAccess)> {
        let Some(db_id) = self.addressed(name, capability.is_some()).await? else {
            return Err(match self.left(name).await? {
                Some(db) => self.unserved(db, user, capability).await?,
                None => not_bound(),
            });
        };
        let access = self.attachment_access(Db(db_id.uuid())).await?;
        if !access.admits(user) {
            return Err(self.unserved(Db(db_id.uuid()), user, capability).await?);
        }
        let covered = match capability {
            Some(capability) => Some(self.covers(capability, db_id, &self.feed_key(db_id).await?)),
            None => None,
        };
        if !step::not_held_back(covered) { return Err(not_bound()); }
        Ok((db_id, access))
    }

    /// The rule of [`Self::admit`] for a database whose name, access and birth key were read before and still stand.
    pub(crate) fn readmits(
        &self, db_id: DatabaseId, access: &AttachmentAccess, birth_key: Option<&[u8]>,
        user: Option<rtdb_domain::tenant::TenantMember<'_>>, capability: Option<&rtdb_trust::session::DatabaseSession>,
    ) -> bool {
        let covered = match (capability, birth_key) {
            (Some(capability), Some(birth_key)) => Some(self.covers(capability, db_id, birth_key)),
            (Some(_), None) => Some(false),
            (None, _) => None,
        };
        access.admits(user) && step::not_held_back(covered)
    }

    /// Whether `capability` is one of this pool and reaches `db_id`, born with `birth_key`.
    fn covers(&self, capability: &rtdb_trust::session::DatabaseSession, db_id: DatabaseId, birth_key: &[u8]) -> bool {
        step::opens(capability.pool().as_str() == self.pool.as_str(), reaches(capability.coverage(), db_id, birth_key))
    }

    /// The database that a name belongs to which serves nothing in this pool, unless that database ended.
    async fn left(&self, name: &str) -> Result<Option<Db>> {
        if named_id(name).is_some() { return Ok(None); }
        Ok(match self.records.name_place(&self.cell, name).await? {
            NamePlace::Bound { db, .. } | NamePlace::Moving(db) | NamePlace::Unserved { db, .. } => Some(db),
            NamePlace::Dropped { .. } | NamePlace::Unrouted => None,
        })
    }

    /// The refusal of a request for `db`, which this pool does not serve. The route is read before the birth record, which a
    /// disposal deletes last. A caller hears of the pool on the route only if its capability covers that pool.
    /// The standing is read too: the birth record of a lost database never goes, and that of a dropped one
    /// stays as long as its disposal waits.
    async fn unserved(
        &self, db: Db, user: Option<rtdb_domain::tenant::TenantMember<'_>>,
        capability: Option<&rtdb_trust::session::DatabaseSession>,
    ) -> Result<Anomaly> {
        let records = &self.records;
        let route = self.route_elsewhere(db).await?;
        let Some(binding) = records.binding(&self.cell, db).await? else { return Ok(not_bound()) };
        let birth_key = rtdb_domain::feed_key::at_birth(&binding.birth.feed_key, db.0);
        let covered = capability.map(|capability| self.covers(capability, DatabaseId::from(db.0), &birth_key));
        if !may_hear(binding.access.is_hidden(), binding.access.admits(user), covered) {
            return Ok(not_bound());
        }
        let told = |route: &RouteRecord| step::not_held_back(capability.map(|capability| covers_pool(capability.pool_ceiling(), &route.pool)));
        self.left_here(db, route.filter(told)).await
    }

    async fn route_elsewhere(&self, db: Db) -> Result<Option<RouteRecord>> {
        let route = self.records.read_route(&self.cell, db).await?;
        Ok(route.map(|route| route.value).filter(|route| step::leads_away(route.pool == self.pool)))
    }

    /// [`Self::unserved`] for a caller of this node, which asks by id and needs no permission to hear the answer.
    pub(crate) async fn unplaced(&self, db: Db) -> Result<Anomaly> {
        let route = self.route_elsewhere(db).await?;
        if self.records.named(&self.cell, db).await?.is_none() { return Ok(not_bound()); }
        self.left_here(db, route).await
    }

    /// What is told of `db`, whose birth record stands and which this pool does not serve.
    async fn left_here(&self, db: Db, route: Option<RouteRecord>) -> Result<Anomaly> {
        let head = self.head_seen(db).await?;
        Ok(match (gone_answer(head, route.is_some(), true), route) {
            (GoneAnswer::Gone, _) => not_bound(),
            (GoneAnswer::Moved, Some(route)) => Anomaly::moved(route.pool.as_str(), route.generation.0),
            (GoneAnswer::Moved | GoneAnswer::UnderWay, _) => under_way(db),
        })
    }

    async fn head_seen(&self, db: Db) -> Result<HeadSeen> {
        Ok(match self.records.read_standing(&self.cell, db).await? {
            None => HeadSeen::Absent,
            Some(record) if record.value.standing()?.is_ended() => HeadSeen::Ended,
            Some(_) => HeadSeen::Live,
        })
    }

    /// The database that `name` stands for. A `name` in the form of a database id is that id and never a binding: a fork can
    /// have no name, and a database can bear another one's id as its name. Only a capability addresses by id, because it is
    /// checked against the id and the birth key. A configured account is judged by its grant on the text it gives, so an id
    /// would replace the grant on the database's name with the account's default grant.
    async fn addressed(&self, name: &str, by_capability: bool) -> Result<Option<DatabaseId>> {
        if let Some(id) = named_id(name) {
            return Ok(by_capability.then_some(id));
        }
        Ok(self.records.name(&self.pool, name).await?
            .and_then(|name| name.value.serving()).map(|db| DatabaseId::from(db.0)))
    }

    /// The birth feed key of `db_id`, which a feed-key capability must cover to reach it.
    pub async fn feed_key(&self, db_id: DatabaseId) -> Result<Vec<u8>> {
        let db = Db(db_id.uuid());
        let named = self.records.named(&self.cell, db).await?
            .ok_or_else(not_bound)?;
        Ok(rtdb_domain::feed_key::at_birth(&named.value.feed_key, db_id.uuid()))
    }

    /// Open a fixed view only while the same clean park covers its replay.
    /// The log observation includes the installed digest and physical LSN.
    /// Compare the client cut separately because restored versions can differ from LSNs.
    pub(crate) async fn parked_snapshot(
        &self, db_id: DatabaseId, minimum: u64,
    ) -> Result<Option<(crate::cut_views::CutView, rtdb_storage_encoding::coord::Cut)>> {
        let db = Db(db_id.uuid());
        let Some(before) = Observed::read(&self.records, &self.cell, &self.log, db).await? else { return Ok(None) };
        self.open_parked_snapshot(before, minimum).await
    }

    async fn open_parked_snapshot(
        &self, before: Observed, minimum: u64,
    ) -> Result<Option<(crate::cut_views::CutView, rtdb_storage_encoding::coord::Cut)>> {
        use rtdb_cell_registers::standing::{Service, Standing};

        let db = before.db;
        let db_id = DatabaseId::from(db.0);
        let Some(end) = before.parked_end() else { return Ok(None) };
        if !parked_step::may_replay(
            end.version.0, minimum, before.record.value.seat().is_some(), before.record.value.loss().is_some(),
            matches!(&before.standing, Standing::Live { service: Service::Serving { .. }, .. }),
        ) {
            return Ok(None);
        }
        let version = end.version;
        let revision = before.version();
        let parked = before.log.clone();
        let view = self.views.open_cut_view(db_id, crate::cut_views::HeadSelector::Observed(before)).await?;
        self.confirm_parked_snapshot(db, view, (revision, parked), version, minimum).await
    }

    /// The view and its cut, if the log and the standing are still as they were in `parked`, before the replay.
    async fn confirm_parked_snapshot(
        &self, db: Db, view: crate::cut_views::CutView, parked: (u64, crate::observed::LogPlace), version: Version, minimum: u64,
    ) -> Result<Option<(crate::cut_views::CutView, rtdb_storage_encoding::coord::Cut)>> {
        let (revision, parked) = parked;
        let basis = view.handle().applied_head().await?.cut().basis;
        let replayed = parked_step::replayed_through(view.handle().replayed_version().map(|version| version.0), basis.version.0);
        // A writer that opens during replay changes the log, and taking the seat
        // changes the revision even if it parks again without appending.
        let Some(after) = Observed::read(&self.records, &self.cell, &self.log, db).await? else { return Ok(None) };
        let replay = parked_step::replay_result(
            revision, after.version(), parked == after.log, replayed, version.0, basis.database == DatabaseId::from(db.0),
        );
        match parked_step::parked_answer(replay, basis.version.0, minimum) {
            parked_step::ParkedAnswer::Elsewhere => Ok(None),
            parked_step::ParkedAnswer::Damaged => Err(Anomaly::from_code(
                rtdb_log::errors::HEAD_DAMAGED, "The read-only view disagrees with the parked head",
            )),
            parked_step::ParkedAnswer::Serve => Ok(Some((view, basis))),
        }
    }

    /// The followed handle a bounded pool read of `db_id` (`_read`) is served from: one replica per database, shared
    /// by every read of it here, which follows the database's log for as long as reads keep it among this member's
    /// followed databases.
    pub async fn reader(&self, db_id: DatabaseId, _read: &ReplicaRead) -> Result<Arc<DatabaseHandle>> {
        self.follow(db_id).await.map(|pair| pair.0)
    }

    async fn follow(&self, db_id: DatabaseId) -> Result<(Arc<DatabaseHandle>, u64)> {
        let (handle, opened) = self.followers.follow_with(db_id, || open_pool_follower(self.scope(db_id), &self.opener, self.views.claims().clone())).await?;
        if let Err(error) = handle.ensure_follower_runtime() {
            self.followers.discard(db_id, &handle);
            return Err(error);
        }
        Ok((handle, opened))
    }

    /// The number of live replicas retained for reuse, after releasing ended replicas.
    #[cfg(test)]
    pub fn active_followers(&self) -> usize { self.followers.active() }

    /// Releases the cached replica without interrupting reads that already hold it.
    #[cfg(test)]
    pub fn forget_follower(&self, db_id: DatabaseId) { self.followers.forget(db_id); }

    /// Whether a live replica of `db_id` is held here, so that reading it replays nothing.
    pub(crate) fn follows(&self, db_id: DatabaseId) -> bool { self.followers.follows(db_id) }

    #[cfg(test)]
    async fn fresh_head(&self, db_id: DatabaseId, writer_epoch: u64, pool: &str) -> Result<CapturedHead> {
        self.fresh_read(db_id, writer_epoch, pool).await.map(|(_, head)| head)
    }

    /// Captures a scoped head from the pool's log without a writer read index. The replica reads the log to its tip, and the
    /// standing is read after it ([`still_head`]).
    pub async fn fresh_read(
        &self, db_id: DatabaseId, writer_epoch: u64, pool: &str,
    ) -> Result<(Arc<DatabaseHandle>, CapturedHead)> {
        self.scope(db_id).require_pool(Some(pool))?;
        self.fresh(db_id, Some(writer_epoch)).await
    }

    /// Captures the head of a suspended database, whose writer certifies no read. The log confirms it, so it holds every
    /// commit up to the fence and each erase that was acknowledged since, also while a writer is seated to erase. It is
    /// refused once the suspension is lifted: then the writer answers.
    pub async fn suspended_read(&self, db_id: DatabaseId) -> Result<(Arc<DatabaseHandle>, CapturedHead)> {
        self.fresh(db_id, None).await
    }

    fn scope(&self, db_id: DatabaseId) -> StandingScope {
        StandingScope {
            pool: self.pool.clone(), log: self.log.clone(), records: self.records.clone(), db: Db(db_id.uuid()),
        }
    }

    /// `writer_epoch` is the scope that must serve, and `None` asks for a suspension instead.
    async fn fresh(&self, db_id: DatabaseId, writer_epoch: Option<u64>) -> Result<(Arc<DatabaseHandle>, CapturedHead)> {
        let scope = self.scope(db_id);
        for _ in 0..2 {
            let (handle, opened) = self.follow(db_id).await?;
            if let Some(head) = confirmed_head(&scope, &handle, opened, writer_epoch).await? {
                return Ok((handle, head));
            }
            self.followers.discard(db_id, &handle);
        }
        Err(Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "The writer of the followed database changed during the read"))
    }

    /// Principal grants apply only while the published database is placed in this pool.
    pub async fn attachment_access(&self, db: Db) -> Result<AttachmentAccess> {
        let records = &self.records;
        let Some(binding) = records.binding(&self.cell, db).await? else {
            return Ok(AttachmentAccess::default());
        };
        if binding.access.is_hidden() {
            return Ok(binding.access);
        }
        let placed = match binding.birth.name.as_deref() {
            Some(name) => Placed::Name(records.name(&self.pool, name).await?
                .and_then(|name| NameRecord::serving(&name.value)).map(|served| served.0.as_u128())),
            None => Placed::Route { here: records.read_route(&self.cell, db).await?.is_some_and(|route| route.value.pool == self.pool) },
        };
        let bound = serves_here(db.0.as_u128(), placed);
        Ok(if bound { binding.access } else { AttachmentAccess::default() })
    }
}

/// The head that `handle` shows, if it is the database's newest. `opened` is the writer epoch that the replica opened under.
async fn confirmed_head(
    scope: &StandingScope, handle: &DatabaseHandle, opened: u64, writer_epoch: Option<u64>,
) -> Result<Option<CapturedHead>> {
    let Some(captured) = caught_up(handle).await? else { return Ok(None) };
    let checked = match writer_epoch {
        Some(epoch) => scope.checked(epoch).await?,
        None => scope.suspended().await?,
    };
    if !still_head(opened, checked.writer_epoch()) { return Ok(None); }
    let admission = handle.admit_replica_read(&captured, Some(captured.cut().basis.position())).await?;
    Ok(Some(admission.admit_owner(&captured)))
}

/// The head of a replica that caught up, or `None` where the replica ended: it publishes nothing newer, and the next one opens
/// at the current head.
async fn caught_up(handle: &DatabaseHandle) -> Result<Option<UnopenedHead>> {
    let answer = handle.caught_up_follower_head().await;
    if step::opens_again(answer.is_ok(), handle.follower_ended()) { return Ok(None); }
    answer.map(Some)
}

/// What an unknown name is told, and a caller who may not hear that the database exists.
fn not_bound() -> Anomaly {
    Anomaly::gone("The pool has no binding for this database")
}

/// Whether `coverage` reaches `db_id`, born with `birth_key`. A coverage of one database is
/// bound to its birth as well as to its id.
fn reaches(coverage: &Coverage, db_id: DatabaseId, birth_key: &[u8]) -> bool {
    coverage.admits(AccessTarget::Database { id: db_id.0, birth_key })
}

/// The database id that a data request gives where a name stands, in the one spelling that RTDB writes.
fn named_id(name: &str) -> Option<DatabaseId> {
    uuid::Uuid::parse_str(name).ok().filter(|id| step::addresses(id.is_nil(), step::is_id_text(name.as_bytes()))).map(DatabaseId::from)
}

/// Where a read follower finds the home of a database: the member that has the seat in its standing, by the member records the
/// pool advertises. A follower runs no agent, so it reads what a node's presence reads.
pub struct HomeRoute {
    cell: Cell,
    pool: Pool,
    logs: Arc<dyn PoolLogs>,
    records: ControlRecords,
    wall: Arc<dyn bijection_effects::WallClock>,
}

impl HomeRoute {
    pub fn new(cell: Cell, pool: Pool, logs: Arc<dyn PoolLogs>, records: ControlRecords, wall: Arc<dyn bijection_effects::WallClock>) -> Self {
        Self { cell, pool, logs, records, wall }
    }

    /// The pool of home and its log, connected with this node's own authority.
    pub(crate) async fn address_of(&self, db_id: DatabaseId) -> Result<(Pool, ScopedLog)> {
        let pool = self.records.read_route(&self.cell, Db(db_id.uuid())).await?
            .map_or_else(|| self.pool.clone(), |route| route.value.pool);
        if !self.records.same_shard_scope(&self.pool, &pool).await? {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "Home lies outside the shard seat's class or storage domain"));
        }
        let log = self.logs.of(&pool).await?;
        Ok((pool, log))
    }

    /// Membership evidence for the node that writes `db_id` now.
    pub async fn peer_of(&self, db_id: DatabaseId, budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<HomeWriter> {
        let open = async {
            let (pool, log) = self.address_of(db_id).await?;
            let observed = Observed::read(&self.records, &self.cell, &log, Db(db_id.uuid())).await?;
            let Some(writer) = observed.as_ref().and_then(Observed::writer) else { return Ok(HomeWriter::Unknown) };
            Membership::resolve_home_writer(&self.records, &self.cell, &self.pool, &pool, writer.key, self.wall.as_ref(), budget).await
        };
        budget.run(open).await.unwrap_or(Ok(HomeWriter::Unknown))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_history::attachment::read_bound::ReadConsistency;
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;
    use crate::test_support::{cell_logs::CellLogs, claims, hosted_cell::HostedCell};

    use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
    use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};

    fn views(pool: Pool, cell: &HostedCell) -> CutViews {
        CutViews::new(pool, cell.logs().observer_pool(), cell.records(), cell.storage().clone(), claims::kept(), rtdb_budget::memory::MemoryBudget::new(64 << 20), 1 << 20, 64)
    }


    fn pool_reads(cell: &HostedCell) -> PoolReads {
        let scope = CellLogs::scope();
        PoolReads::new(PoolReadsParts {
            cell: Cell::new(scope.cell.as_str()), records: cell.records(),
            views: views(Pool::new(scope.pool.name.as_str()), cell), max_followed: 2,
        })
    }

    fn put(key: u8, table: &str) -> GuardedWrite {
        let row = Row {
            id: EntityId::Integer(i64::from(key)), valid: None,
            cells: [("text".into(), TxCell::Value(Value::Utf8(table.into())))].into(),
        };
        GuardedWrite {
            adapter: None, request_digest: None, request_memory: None, 
            anchor: Default::default(), key: rtdb_domain::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
            require: vec![], window: Window::default(), guards: vec![], otherwise: Effects::default(), requires: vec![],
            then: RowEffect::Put { table: TableRef::new("public", table), rows: vec![row], if_absent: false }.into(),
        }
    }

    async fn standing(cell: &HostedCell, id: Uuid) -> rtdb_store::register::Tagged<rtdb_cell_registers::records::StandingRecord> {
        cell.records().read_standing(&Cell::new(CellLogs::scope().cell.as_str()), Db(id)).await.unwrap().unwrap()
    }

    async fn epoch(cell: &HostedCell, id: Uuid) -> u64 {
        standing(cell, id).await.value.last_epoch()
    }

    #[tokio::test]
    async fn a_clean_park_serves_a_fixed_head_and_retained_cut_without_a_writer_or_follower() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(35);
        let db = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        let first = writer.transact(put(1, "first")).await.unwrap();
        writer.transact(put(2, "second")).await.unwrap();
        cell.park(id, &writer).await;
        let reads = pool_reads(&cell);
        let before = standing(&cell, id).await.value;
        let sealed = cell.observer_log().state(db).await.unwrap();
        assert!(matches!(sealed, Some(rtdb_log::State::Parked { .. })));

        let (view, basis) = reads.parked_snapshot(db, first.basis.position()).await.unwrap().unwrap();
        assert_eq!(view.handle().local_writer_epoch().await, None);
        assert!(!view.handle().follows() && !view.handle().is_seat());
        let fixed = view.handle().applied_head().await.unwrap();
        assert_eq!(fixed.cut().basis, basis);
        let head = view.admission().mask(&fixed);
        let table = TableRef::new("public", "first");
        let at = rtdb_storage_encoding::coord::TimedCut { basis: first.basis, system_time: first.system_time };
        assert!(head.read(at, std::slice::from_ref(&table)).await.unwrap().contains_table(&table));
        assert!(fixed.contains_table(&TableRef::new("public", "second")));
        assert!(reads.parked_snapshot(db, basis.position() + 1).await.unwrap().is_none());
        assert_eq!(reads.active_followers(), 0);
        assert_eq!(standing(&cell, id).await.value, before);
        assert_eq!(cell.observer_log().state(db).await.unwrap(), sealed);
    }

    #[tokio::test]
    async fn an_upgrade_between_observation_and_capture_invalidates_even_a_reparked_head() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(36);
        let db = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        writer.transact(put(1, "initial")).await.unwrap();
        cell.park(id, &writer).await;
        let reads = pool_reads(&cell);
        let before = Observed::read(&reads.records, &reads.cell, &reads.log, Db(id)).await.unwrap().unwrap();
        let (fixed, prior) = reads.parked_snapshot(db, 0).await.unwrap().unwrap();

        let next = cell.writer(id, 2).await;
        let commit = next.transact(put(2, "later")).await.unwrap();
        assert!(commit.basis.position() > prior.position());
        assert!(reads.parked_snapshot(db, 0).await.unwrap().is_none());
        assert_eq!(fixed.handle().applied_head().await.unwrap().cut().basis, prior);
        cell.park(id, &next).await;
        assert!(reads.open_parked_snapshot(before, 0).await.unwrap().is_none());
        let (latest, current) = reads.parked_snapshot(db, 0).await.unwrap().unwrap();
        assert!(current.position() >= commit.basis.position());
        assert!(latest.handle().applied_head().await.unwrap().contains_table(&TableRef::new("public", "later")));
    }

    #[tokio::test]
    async fn a_delivery_from_a_parked_view_checks_erases_by_the_next_writer() {
        use rtdb_database::read_progress::InflightBasis;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(37);
        let db = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        writer.transact(put(1, "private")).await.unwrap();
        cell.park(id, &writer).await;
        let reads = pool_reads(&cell);
        let (view, _) = reads.parked_snapshot(db, 0).await.unwrap().unwrap();
        let inflight = InflightBasis::of(&view.admission().mask(&view.handle().applied_head().await.unwrap()));
        view.handle().check_erased_since(&inflight).await.unwrap();

        let next = cell.writer(id, 2).await;
        cell.pass_writes();
        let erased = next.transact(GuardedWrite {
            then: RowEffect::Erase {
                table: TableRef::new("public", "private"), ids: vec![EntityId::Integer(1)],
            }.into(),
            ..put(2, "private")
        }).await.unwrap();
        cell.past_lease();
        cell.set_time(erased.system_time.0 + 86_400_000_000);
        let refused = view.handle().check_erased_since(&inflight).await.expect_err("the captured row was erased");
        assert_eq!(refused.code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
    }

    #[tokio::test]
    async fn fresh_pool_capture_sees_a_later_commit_after_the_writer_shuts_down() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(31);
        let db = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        let reads = pool_reads(&cell);
        let (reader, _) = reads.follow(db).await.unwrap();
        assert_eq!(reader.local_writer_epoch().await, None);
        let table = TableRef::new("public", "later");
        assert!(!reader.follower_head().unwrap().contains_table(&table));
        let committed = writer.transact(put(1, "later")).await.unwrap();
        writer.shutdown().await.unwrap();
        drop(writer);

        let current = epoch(&cell, id).await;
        let pool = reads.pool().as_str();
        let head = reads.fresh_head(db, current, pool).await.unwrap();
        assert!(head.cut().basis.position() >= committed.basis.position());
        assert!(head.read(head.cut(), std::slice::from_ref(&table)).await.unwrap().contains_table(&table));
        assert!(Arc::ptr_eq(&reader, &reads.follow(db).await.unwrap().0));
        assert_eq!(reads.fresh_head(db, current + 1, pool).await.unwrap_err().code, rtdb_writer::errors::WRITER_EPOCH_STALE);
        assert_eq!(reads.fresh_head(db, current, "other").await.unwrap_err().code, rtdb_writer::errors::WORKLOAD_GRANT);
    }

    #[tokio::test]
    async fn a_suspended_head_is_read_through_its_last_commit_and_only_while_the_suspension_stands() {
        use rtdb_cell_registers::standing::{SuspensionCut, SuspensionId, SuspensionParty};

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(34);
        let db = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        let reads = pool_reads(&cell);
        writer.transact(put(1, "before")).await.unwrap();
        reads.follow(db).await.unwrap();
        let hold = writer.transact(put(2, "hold")).await.unwrap();
        cell.park(id, &writer).await;
        drop(writer);
        assert_eq!(reads.suspended_read(db).await.err().unwrap().code, rtdb_value::errors::FOLLOWER_UNAVAILABLE, "nothing is suspended");

        let before = standing(&cell, id).await;
        let end = *before.value.parked_at(cell.observer_log().tip(db).await.unwrap()).unwrap();
        let cut = SuspensionCut {
            head_position: end.through, cut_version: end.version, head_version: before.value.revision(), time_micros: end.time_micros,
            frame_digest: None,
        };
        let suspended = before.value.standing().unwrap().suspend_at(SuspensionId {
            database_id: id, writer_epoch: before.value.last_epoch(), retry_key: b"k".to_vec(), began_by: SuspensionParty::caller("owner"),
        }, cut, None).unwrap();
        cell.records().replace_standing(&Cell::new(CellLogs::scope().cell.as_str()), &before, &suspended).await.unwrap();

        assert!(reads.parked_snapshot(db, 0).await.unwrap().is_none());
        let current = epoch(&cell, id).await;
        assert!(reads.fresh_head(db, current, reads.pool().as_str()).await.is_err(), "a scoped read stays refused");
        let (_, head) = reads.suspended_read(db).await.unwrap();
        assert_eq!(head.cut().basis.position(), hold.basis.position());
        let table = TableRef::new("public", "hold");
        assert!(head.read(head.cut(), std::slice::from_ref(&table)).await.unwrap().contains_table(&table));
    }

    #[tokio::test]
    async fn a_parked_parent_wakes_and_advances_independently_of_its_shared_fork_root() {
        use rtdb_fold_contract::{durable_roots::ForkCut, head::DEFAULT_HISTORY_WINDOW};

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let (parent, child) = (Uuid::from_u128(32), Uuid::from_u128(33));
        let (db, fork) = (DatabaseId::from(parent), DatabaseId::from(child));
        cell.create(parent).await;
        let writer = cell.writer(parent, 1).await;
        writer.transact(put(1, "inherited")).await.unwrap();
        let (at, root) = writer.retained_root(None).await.unwrap();
        cell.logs().bear_fork(child, parent, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();

        let reads = pool_reads(&cell);
        let pool = reads.pool().as_str();
        let (old, _) = reads.follow(db).await.unwrap();
        cell.park(parent, &writer).await;
        drop(writer);
        let inherited = TableRef::new("public", "inherited");
        let cold = reads.fresh_head(db, epoch(&cell, parent).await, pool).await.unwrap();
        assert!(cold.contains_table(&inherited));
        assert_eq!(reads.active_followers(), 0);

        let awake = cell.writer(parent, 2).await;
        let (new, _) = reads.follow(db).await.unwrap();
        assert!(!Arc::ptr_eq(&old, &new));
        let commit = awake.transact(put(2, "parent_only")).await.unwrap();
        let head = reads.fresh_head(db, epoch(&cell, parent).await, pool).await.unwrap();
        let added = TableRef::new("public", "parent_only");
        assert!(head.cut().basis.position() >= commit.basis.position());
        assert!(head.contains_table(&added));
        let _child_writer = cell.writer(child, 1).await;
        let branch = reads.fresh_head(fork, epoch(&cell, child).await, pool).await.unwrap();
        let read = branch.read(branch.cut(), std::slice::from_ref(&inherited)).await.unwrap();
        assert!(read.contains_table(&inherited));
        assert!(!branch.contains_table(&added));
        assert_eq!(reads.active_followers(), 2);
        reads.forget_follower(db);
        assert_eq!(reads.active_followers(), 1);
        assert!(new.follower_head().unwrap().contains_table(&added));
    }

    #[tokio::test]
    async fn pool_admission_hides_absent_unprovisioned_and_unauthorized_databases_equally() {
        use rtdb_cell_registers::records::NamedRecord;
        use rtdb_history::attachment::tenant_access::TenantAccess;

        let host = HostedCell::new(Arc::new(|| Timestamp(10)));
        let scope = CellLogs::scope();
        let cell = Cell::new(scope.cell.as_str());
        let pool = Pool::new(scope.pool.name.as_str());
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let unprovisioned = Db(Uuid::from_u128(21));
        let provisioned = Db(Uuid::from_u128(22));
        records.create_named(&cell, unprovisioned, &NamedRecord::new("unprovisioned", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
        records.create_named(&cell, provisioned, &NamedRecord {
            birth_access: Some(TenantAccess::restricted(rtdb_domain::tenant::DatabaseAudience::for_local(
                rtdb_domain::names::CellName::try_from(cell.to_string()).unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None,
            ).unwrap(), Default::default())),
            ..NamedRecord::new("provisioned", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
        for (name, db) in [("unprovisioned", unprovisioned), ("provisioned", provisioned)] {
            records.put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
        }
        let reads = PoolReads::new(PoolReadsParts {
            cell, records: records.clone(), views: views(pool, &host), max_followed: 1,
        });
        let absent = reads.admit("absent", Some(rtdb_domain::tenant::TenantMember::Local { subject: "bob", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }), None).await.unwrap_err();
        assert!(absent.is_gone());
        assert_eq!(reads.admit("unprovisioned", Some(rtdb_domain::tenant::TenantMember::Local { subject: "bob", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }), None).await.unwrap_err(), absent);
        assert_eq!(reads.admit("provisioned", Some(rtdb_domain::tenant::TenantMember::Local { subject: "bob", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }), None).await.unwrap_err(), absent);
        assert_eq!(reads.admit("provisioned", Some(rtdb_domain::tenant::TenantMember::Local { subject: "alice", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }), None).await.unwrap().0, DatabaseId::from(provisioned.0));
    }

    #[tokio::test]
    async fn a_name_that_left_the_pool_is_moved_or_under_way_and_gone_only_without_its_birth_record() {
        use rtdb_cell_registers::records::{NamedRecord, RouteClaim};
        use rtdb_history::attachment::tenant_access::TenantAccess;

        let host = HostedCell::new(Arc::new(|| Timestamp(10)));
        let scope = CellLogs::scope();
        let cell = Cell::new(scope.cell.as_str());
        let (pool, elsewhere) = (Pool::new(scope.pool.name.as_str()), Pool::new("elsewhere"));
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let statement = || rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
        let [open, closed] = [41, 42].map(|id| Db(Uuid::from_u128(id)));
        for (name, db, access) in [("open", open, Some(TenantAccess::Open)), ("closed", closed, None)] {
            records.create_named(&cell, db, &NamedRecord { birth_access: access, ..NamedRecord::new(name, statement()) }).await.unwrap();
            records.claim_route(&cell, name, &pool, db, true).await.unwrap();
        }
        let reads = PoolReads::new(PoolReadsParts {
            cell: cell.clone(), records: records.clone(), views: views(pool.clone(), &host), max_followed: 1,
        });
        let refused = |name: &'static str| { let reads = &reads; async move { reads.admit(name, None, None).await.unwrap_err() } };
        assert_eq!(refused("open").await.code, rtdb_cell_registers::errors::DATABASE_UNDER_WAY, "a birth binds the name last");
        assert!(refused("closed").await.is_gone(), "a caller whom the birth refuses hears nothing");

        for (name, db) in [("open", open), ("closed", closed)] {
            records.bind_name(&cell, &pool, name, db, RouteClaim::Claim).await.unwrap();
            records.bind_name(&cell, &elsewhere, name, db, RouteClaim::Keep).await.unwrap();
            let bound = records.name(&pool, name).await.unwrap();
            records.put_name(&pool, name, bound.as_ref(), &NameRecord::Moved { db, pool: elsewhere.clone() }).await.unwrap();
        }
        assert_eq!(refused("open").await.code, rtdb_cell_registers::errors::DATABASE_UNDER_WAY, "the route still names the source");
        for (name, db) in [("open", open), ("closed", closed)] {
            records.move_route(&cell, name, &pool, &elsewhere, db).await.unwrap();
        }
        assert_eq!(refused("open").await.moved_to().map(|(pool, _)| pool.to_owned()), Some("elsewhere".to_owned()));
        assert!(refused("closed").await.is_gone());

        records.forget_named(&cell, open).await.unwrap();
        assert!(refused("open").await.is_gone());
    }

    #[tokio::test]
    async fn a_name_that_no_birth_bound_is_gone_once_its_database_ended() {
        use rtdb_cell_registers::records::NamedRecord;
        use rtdb_history::attachment::tenant_access::TenantAccess;

        let host = HostedCell::new(Arc::new(|| Timestamp(10)));
        let scope = CellLogs::scope();
        let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
        let records = host.records();
        let db = Db(Uuid::from_u128(43));
        let statement = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
        let birth = NamedRecord { birth_access: Some(TenantAccess::Open), ..NamedRecord::new("stopped", statement) };
        records.create_named(&cell, db, &birth).await.unwrap();
        records.claim_route(&cell, "stopped", &pool, db, true).await.unwrap();
        let reads = PoolReads::new(PoolReadsParts {
            cell, records: records.clone(), views: views(pool, &host), max_followed: 1,
        });
        let under_way = rtdb_cell_registers::errors::DATABASE_UNDER_WAY;
        assert_eq!(reads.admit("stopped", None, None).await.unwrap_err().code, under_way, "nothing was born yet");
        host.create(db.0).await;
        assert_eq!(reads.admit("stopped", None, None).await.unwrap_err().code, under_way, "the name is bound last");
        host.logs().end(db.0).await.unwrap();
        assert!(reads.admit("stopped", None, None).await.unwrap_err().is_gone(), "the birth record outlives the End");
        assert!(reads.unplaced(db).await.unwrap().is_gone());
    }

    #[tokio::test]
    async fn only_a_capability_addresses_a_database_by_its_id_and_an_id_is_never_a_binding() {
        use rtdb_cell_registers::records::NamedRecord;
        use rtdb_history::attachment::tenant_access::TenantAccess;

        let host = HostedCell::new(Arc::new(|| Timestamp(10)));
        let scope = CellLogs::scope();
        let cell = Cell::new(scope.cell.as_str());
        let (pool, elsewhere) = (Pool::new(scope.pool.name.as_str()), Pool::new("elsewhere"));
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let statement = || rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
        let [unnamed, away, named, decoy] = [31, 32, 33, 34].map(|id| Db(Uuid::from_u128(id)));
        for (db, at) in [(unnamed, &pool), (away, &elsewhere)] {
            records.create_named(&cell, db, &NamedRecord {
                name: None, birth_access: Some(TenantAccess::Open), ..NamedRecord::new("unused", statement())
            }).await.unwrap();
            records.publish_unnamed_route(&cell, at, db).await.unwrap();
        }
        let borrowed = unnamed.to_string();
        for (name, db) in [("named", named), (borrowed.as_str(), decoy)] {
            records.create_named(&cell, db, &NamedRecord {
                birth_access: Some(TenantAccess::Open), ..NamedRecord::new(name, statement())
            }).await.unwrap();
            records.put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
        }
        let cell_name = cell.clone();
        let reads = PoolReads::new(PoolReadsParts {
            cell, records: records.clone(), views: views(pool, &host), max_followed: 1,
        });
        for db in [unnamed, named] {
            let id = DatabaseId::from(db.0);
            assert_eq!(reads.addressed(&db.to_string(), true).await.unwrap(), Some(id));
            assert_eq!(reads.attachment_access(db).await.unwrap(), AttachmentAccess::Open);
            assert!(reads.admit(&db.to_string(), None, None).await.unwrap_err().is_gone(), "a configured account gives a name");
        }
        assert_eq!(reads.admit("named", None, None).await.unwrap().0, DatabaseId::from(named.0));
        assert_eq!(reads.attachment_access(away).await.unwrap(), AttachmentAccess::Closed, "another pool serves it");
        assert_eq!(reads.attachment_access(Db(Uuid::from_u128(35))).await.unwrap(), AttachmentAccess::Closed);
        let (stopped, never) = (Db(Uuid::from_u128(36)), Db(Uuid::from_u128(35)));
        records.create_named(&cell_name, stopped, &NamedRecord { name: None, ..NamedRecord::new("unused", statement()) }).await.unwrap();
        assert_eq!(reads.unplaced(stopped).await.unwrap().code, rtdb_cell_registers::errors::DATABASE_UNDER_WAY, "its birth can still finish");
        assert_eq!(reads.unplaced(away).await.unwrap().moved_to().map(|(pool, _)| pool.to_owned()), Some("elsewhere".to_owned()));
        assert!(reads.unplaced(never).await.unwrap().is_gone());
        assert_eq!(reads.addressed(&unnamed.0.simple().to_string(), true).await.unwrap(), None, "one spelling only");
    }

    #[tokio::test]
    async fn bounded_pool_reads_share_a_never_placed_follower() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(14);
        cell.create(id).await;
        let _writer = cell.writer(id, 1).await;
        let scope = CellLogs::scope();
        let reads = PoolReads::new(PoolReadsParts {
            cell: Cell::new(scope.cell.as_str()),
            records: cell.records(),
            views: views(Pool::new(scope.pool.to_string()), &cell),
            max_followed: 2,
        });
        let db_id = DatabaseId::from(id);
        let ReadConsistency::Bounded(read) = ReadConsistency::of(None, Some(0), None) else { unreachable!() };
        let (first, second) = futures::try_join!(reads.reader(db_id, &read), reads.reader(db_id, &read)).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(first.follows());
        let first = first.follower_runtime().unwrap().unwrap();
        let second = second.follower_runtime().unwrap().unwrap();
        assert!(first.generation == second.generation);
    }

    #[tokio::test]
    async fn a_followed_reader_checks_its_scope_against_the_standing_without_a_seat() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(11);
        cell.create(id).await;
        let pool = Pool::new(CellLogs::scope().pool.to_string());
        let scope = StandingScope { pool: pool.clone(), log: cell.logs().observer_pool(), records: cell.records(), db: Db(id) };
        let (reader, _) = open_pool_follower(scope, cell.storage(), claims::kept()).await.unwrap();
        assert!(reader.follows());
        assert_eq!(
            reader.adapter_scope(1, Some("another-pool")).await.unwrap_err().code,
            rtdb_writer::errors::WORKLOAD_GRANT,
        );

        let _writer = cell.writer(id, 1).await;
        let epoch = epoch(&cell, id).await;
        reader.adapter_scope(epoch, Some(pool.as_str())).await.unwrap();
        reader.adapter_scope(epoch, None).await.unwrap();
        assert_eq!(
            reader.adapter_scope(epoch + 1, Some(pool.as_str())).await.unwrap_err().code,
            rtdb_writer::errors::WRITER_EPOCH_STALE,
        );
    }
}

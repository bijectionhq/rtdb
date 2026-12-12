//! A pool member's reads of databases it may not write (Passive Object).
//!
//! A node and a follower serve a bounded pool read alike: the name resolves through the pool's `name/` binding, the
//! tenant's provisioned access admits the caller, and the read is served from a followed handle ([`Followers`]) whose
//! replica folds the database's log. A [`ReplicaRead`] carries the caller's bound or the writer's certified cut.
//! The reader's scope check reads the database's own log
//! ([`open_adapter_reader`]), so a process that seats no writer serves the same reads under
//! the same checks.

use rtdb_log::{PoolLog, log_error};
use crate::standing::{Standing, StandingScope};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::DatabaseOpener;
use std::sync::{Arc, OnceLock};

use rtdb_database::{DatabaseHandle, ReplicaRead};
use crate::followers::Followers;
use crate::membership::{MemberStatus, Membership};
use rtdb_database::attached::TenantAccess;
use crate::records::{NameRecord};
use crate::registers::Registers;

mod family;
pub use family::{FamilyMember, FamilyRoster};

/// What a pool member's reads are built over.
pub struct PoolReadsParts {
    pub cell: Cell,
    pub pool: Pool,
    pub registers: Registers,
    /// The pool's own log, whose databases the reads follow.
    pub log: PoolLog,
    /// Opens a followed database's read-only seat.
    pub opener: DatabaseOpener,
    /// How many databases the member follows at once.
    pub max_followed: usize,
    /// How a read follower process reaches home, `None` for a node, which dials home as a shard's writer and never as a follower.
    pub home: Option<Arc<dyn FollowerHome>>,
}

/// How a read follower reaches the home of a database (SHARD-v2 ix-interface 2): the port a followed handle of a database with
/// shards seated on other nodes holds its cut by a read lease through ([`attach_home_port`]).
pub trait FollowerHome: Send + Sync {
    /// The port to the home of `database`, dialed lazily and re-resolved at each dial, since home moves.
    fn port_of(&self, database: DatabaseId) -> Arc<dyn rtdb_shard::ShardPort>;
}

/// The Home operations a placed owner feed can request after admission.
pub struct OwnerFeedHome(Arc<dyn FollowerHome>);

/// Holds Home's backstop lease for the lifetime of an owner feed.
pub struct OwnerFeedRegistration {
    _registration: rtdb_shard::HomeRegistration,
}

impl OwnerFeedHome {
    pub fn new(home: Arc<dyn FollowerHome>) -> Self { Self(home) }

    pub async fn register(&self, database: DatabaseId) -> Result<OwnerFeedRegistration> {
        let registration = rtdb_shard::HomeRegistration::open(self.0.port_of(database)).await?;
        Ok(OwnerFeedRegistration { _registration: registration })
    }

    pub async fn request_mark(&self, database: DatabaseId, through: rtdb_value::coord::Version, principal: [u8; 32]) -> Result<()> {
        self.0.port_of(database).mark(through, Some(principal)).await.map(|_| ())
    }
}

pub struct PoolReads {
    cell: Cell,
    pool: Pool,
    registers: Registers,
    log: PoolLog,
    opener: DatabaseOpener,
    followers: Followers,
    /// Set once: a process hands it at assembly, and a node once its agent exists ([`PoolReads::attach_home`]).
    home: OnceLock<Arc<dyn FollowerHome>>,
}

impl PoolReads {
    pub fn new(parts: PoolReadsParts) -> Self {
        let PoolReadsParts { cell, pool, registers, log, opener, max_followed, home } = parts;
        Self { cell, pool, registers, log, opener, followers: Followers::new(max_followed), home: home.map(OnceLock::from).unwrap_or_default() }
    }

    /// Gives these reads their route to home, once: a node (SHARD-v2 ix-interface 2) dials it as a pool member that names no shard,
    /// which home serves the follower calls alone.
    pub fn attach_home(&self, home: Arc<dyn FollowerHome>) { let _ = self.home.set(home); }

    pub fn pool(&self) -> &Pool { &self.pool }

    /// The database `name` serves in this pool, if `user` may reach it.
    pub async fn admit(&self, name: &str, user: Option<&str>) -> Result<DatabaseId> {
        let db_id = self.registers.control_records().name(&self.pool, name).await?
            .and_then(|name| name.value.serving()).map(|db| DatabaseId::from(db.0))
            .ok_or_else(|| Anomaly::gone("The pool has no binding for this database"))?;
        if self.tenant_access(Db(db_id.uuid())).await?.is_some_and(|access| !access.admits(user)) {
            return Err(Anomaly::from_code(crate::errors::ADAPTER_ACCESS, "This principal cannot access the database"));
        }
        Ok(db_id)
    }

    /// The birth feed key of `db_id`, which a feed-key capability must cover to reach it.
    pub async fn feed_key(&self, db_id: DatabaseId) -> Result<Vec<u8>> {
        let db = Db(db_id.uuid());
        let named = self.registers.control_records().named(&self.cell, db).await?
            .ok_or_else(|| Anomaly::gone("The pool has no binding for this database"))?;
        Ok(rtdb_log::feed_key::at_birth(&named.value.feed_key, db_id.uuid()))
    }

    /// The followed handle a bounded pool read of `db_id` (`_read`) is served from: one replica per database, shared
    /// by every read of it here, which follows the database's log for as long as reads keep it among this member's
    /// followed databases.
    pub async fn reader(&self, db_id: DatabaseId, _read: &ReplicaRead) -> Result<Arc<DatabaseHandle>> {
        let handle = self.followers.follow(db_id, || {
            open_adapter_reader(&self.pool, &self.log, &self.opener, db_id, self.home.get())
        }).await?;
        // A handle opened before the database was sharded gains its port here, without being reopened.
        ensure_home_port(&handle, db_id, self.home.get());
        Ok(handle)
    }

    /// Principal grants apply only while the published database is placed in this pool.
    pub async fn tenant_access(&self, db: Db) -> Result<Option<TenantAccess>> {
        let records = self.registers.control_records();
        let Some(binding) = records.binding(&self.cell, db).await? else { return Ok(None); };
        let Some(access) = binding.access else { return Ok(None); };
        let bound = match binding.birth.name.as_deref() {
            Some(name) => records.name(&self.pool, name).await?.and_then(|name| NameRecord::serving(&name.value)) == Some(db),
            None => records.read_route(&self.cell, db).await?.is_some_and(|route| route.value.pool == self.pool),
        };
        Ok(Some(if bound { access } else { TenantAccess::Hidden }))
    }
}

/// Follows `db_id` of `pool` for adapter reads from its current head in `log`, opened through `opener`, with the scope
/// check its reads run, and the port to home of a read follower ([`attach_home_port`]).
pub(crate) async fn open_adapter_reader(
    pool: &Pool, log: &PoolLog, opener: &DatabaseOpener, db_id: rtdb_value::coord::DatabaseId, home: Option<&Arc<dyn FollowerHome>>,
) -> Result<DatabaseHandle> {
    let db = Db(db_id.uuid());
    let read = log.database(db.0);
    let head = read.head().await.map_err(log_error)?;
    rtdb_log::checked_head(&read, &head.value)?;
    let control = rtdb_log::DatabaseLog::control_annex(&head).map_err(log_error)?;
    Standing::decode(&control)?.require_unquarantined(db)?;
    let buffers = opener.buffers();
    let database = opener.reader_at_head(read, head, buffers.object_store().as_ref(), None).await?;
    let followed = DatabaseHandle::follow_pool(Arc::new(database), Arc::new(StandingScope { pool: pool.clone(), log: log.database(db.0) })).await?;
    attach_home_port(followed, db_id, home).await
}

/// Where a read follower finds the home of a database: the member the database's head names as its writer, by the member records
/// the pool advertises. A follower runs no agent, so it reads what a node's presence reads.
pub struct HomeRoute {
    pool: Pool,
    log: PoolLog,
    records: crate::records::ControlRecords,
    wall: Arc<dyn rtdb_effects::WallClock>,
}

impl HomeRoute {
    pub fn new(pool: Pool, log: PoolLog, records: crate::records::ControlRecords, wall: Arc<dyn rtdb_effects::WallClock>) -> Self {
        Self { pool, log, records, wall }
    }

    /// The physical address of home, read through this node’s own authenticated Logkeeper client.
    pub(crate) async fn address_of(&self, db_id: DatabaseId) -> Result<(Pool, PoolLog)> {
        let cell = Cell::new(self.log.scope.cell.as_str());
        let pool = self.records.read_route(&cell, Db(db_id.uuid())).await?
            .map_or_else(|| self.pool.clone(), |route| route.value.pool);
        if !self.records.same_shard_scope(&self.pool, &pool).await? {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "Home lies outside the shard seat's class or storage domain"));
        }
        let mut log = self.log.clone();
        log.scope.pool = logkeeper_contract::PoolId::new(pool.as_str()).ok_or_else(||
            Anomaly::from_code(crate::errors::POOL, "The home route has an invalid pool name"))?;
        Ok((pool, log))
    }

    /// The peer address and pool of the node that writes `db_id` now.
    pub async fn addr_of(&self, db_id: DatabaseId) -> Result<Option<(Pool, String)>> {
        let (pool, log) = self.address_of(db_id).await?;
        let head = log.database(db_id.uuid()).head().await.map_err(log_error)?;
        let logkeeper_contract::Head::Hot { writer, .. } = head.value else { return Ok(None) };
        let now = crate::wall_millis(self.wall.as_ref());
        let record = if pool == self.pool {
            self.records.member_by_writer(&pool, writer, now).await?
        } else {
            let Some(view) = Membership::published(&self.records, &pool).await? else { return Ok(None) };
            match view.by_writer_key(writer, now) {
                MemberStatus::Live(record) => Some(record),
                _ => None,
            }
        };
        Ok(record.filter(|record| record.is_node()).map(|record| (pool, record.addr().to_owned())))
    }
}

/// Gives `followed` the port to home of a read follower, when it is opened: the handle is shared by every read of the database
/// ([`Followers`]), so the port is one per database and dials only when a read first takes a lease. A database whose placement
/// places no shard (N = 1), and a process with no `home`, get none and read as before ([`ensure_home_port`] gives it later).
pub async fn attach_home_port(
    followed: DatabaseHandle, db_id: DatabaseId, home: Option<&Arc<dyn FollowerHome>>,
) -> Result<DatabaseHandle> {
    ensure_home_port(&followed, db_id, home);
    Ok(followed)
}

/// Level-triggered: whenever the placement `followed` has applied places a shard and it holds no port to home, it gets one, so a
/// handle opened at N = 1 gains its port after a split without being reopened. Idempotent: one port per database, and an attach
/// that races another (a concurrent read, the open) is a no-op ([`DatabaseHandle::attach_home_port`]). Whether this call attached
/// it. A replica that cannot answer its head attaches nothing; the next call asks again.
pub fn ensure_home_port(followed: &DatabaseHandle, db_id: DatabaseId, home: Option<&Arc<dyn FollowerHome>>) -> bool {
    let Some(home) = home else { return false };
    if !followed.follows() || followed.home_port().is_some() { return false; }
    let Ok(head) = followed.follower_head() else { return false };
    if !head.shard_placement().has_placed_owners() { return false; }
    followed.attach_home_port(home.port_of(db_id))
}

#[cfg(test)]
mod tests {
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;
    use crate::test_support::{cell_logs::CellLogs, placed_cell::PlacedCell};

    /// A home that no read of a database of one shard may dial.
    struct NoHome;

    impl FollowerHome for NoHome {
        fn port_of(&self, _: DatabaseId) -> Arc<dyn rtdb_shard::ShardPort> { panic!("a database with no placed shard asks for no port to home") }
    }

    #[tokio::test]
    async fn a_follower_of_a_database_of_one_shard_holds_no_port_to_home() {
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(12);
        cell.create(id).await;
        let pool = Pool::new(CellLogs::scope().pool.to_string());
        let log = cell.logs().observer_pool();
        let home: Arc<dyn FollowerHome> = Arc::new(NoHome);
        let reader = open_adapter_reader(&pool, &log, cell.storage(), DatabaseId::from(id), Some(&home)).await.unwrap();
        assert!(reader.follows());
        assert!(reader.home_port().is_none(), "N = 1: no port, and the stub home was never asked");
    }

    /// A home port that counts the ports asked of it, over a real in-memory home (a guessed fixture, unrun).
    struct CountingHome(std::sync::atomic::AtomicUsize);

    impl FollowerHome for CountingHome {
        fn port_of(&self, _: DatabaseId) -> Arc<dyn rtdb_shard::ShardPort> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let (home, _log) = rtdb_shard::in_memory_home(rtdb_value::coord::WriterEpoch(1), rtdb_fold_persisted::history::DbHead::genesis([1; 16]));
            home
        }
    }

    /// SHARD-v2 ix-interface 2 (unrun): a handle opened at N = 1 asks no port however often it is read, and attaching a port is
    /// idempotent: raced from many tasks, exactly one attach wins and the handle keeps that port.
    #[tokio::test]
    async fn a_followed_handle_gains_one_port_exactly_once_under_concurrency() {
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(13);
        cell.create(id).await;
        let pool = Pool::new(CellLogs::scope().pool.to_string());
        let log = cell.logs().observer_pool();
        let counting = Arc::new(CountingHome(std::sync::atomic::AtomicUsize::new(0)));
        let home: Arc<dyn FollowerHome> = Arc::clone(&counting) as Arc<dyn FollowerHome>;
        let db_id = DatabaseId::from(id);
        let handle = Arc::new(open_adapter_reader(&pool, &log, cell.storage(), db_id, Some(&home)).await.unwrap());
        for _ in 0..4 { assert!(!ensure_home_port(&handle, db_id, Some(&home)), "N = 1: placement places no shard"); }
        assert_eq!(counting.0.load(std::sync::atomic::Ordering::Relaxed), 0, "no port was asked of home at N = 1");
        // the placement change itself (a split) needs a multi-shard fixture, covered by the host test; here the attach races
        let attached = futures::future::join_all((0..16).map(|_| {
            let (handle, home) = (Arc::clone(&handle), Arc::clone(&home));
            tokio::spawn(async move { handle.attach_home_port(home.port_of(db_id)) })
        })).await;
        assert_eq!(attached.into_iter().filter(|won| *won.as_ref().unwrap()).count(), 1, "one port per database");
        assert!(handle.home_port().is_some());
        assert!(!ensure_home_port(&handle, db_id, Some(&home)), "a handle that holds its port attaches no second");
    }

    #[tokio::test]
    async fn a_followed_reader_checks_its_scope_against_the_database_log_without_a_seat() {
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(11);
        cell.create(id).await;
        let pool = Pool::new(CellLogs::scope().pool.to_string());
        let log = cell.logs().observer_pool();
        let reader = open_adapter_reader(&pool, &log, cell.storage(), DatabaseId::from(id), None).await.unwrap();
        assert!(reader.follows());
        assert_eq!(
            reader.adapter_scope(1, Some("another-pool")).await.unwrap_err().code,
            rtdb_writer::errors::WORKLOAD_GRANT,
        );

        let _writer = cell.writer(id, 1).await;
        let epoch = cell.logs().observer(id).observe_head().await.unwrap().writer_epoch;
        reader.adapter_scope(epoch, Some(pool.as_str())).await.unwrap();
        reader.adapter_scope(epoch, None).await.unwrap();
        assert_eq!(
            reader.adapter_scope(epoch + 1, Some(pool.as_str())).await.unwrap_err().code,
            rtdb_writer::errors::WRITER_EPOCH_STALE,
        );
    }
}

//! A pool member's reads of databases it may not write (Passive Object).
//!
//! A node and a follower serve a bounded pool read alike: the name resolves through the pool's `name/` binding, the
//! tenant's provisioned access admits the caller, and the read is served from a followed handle ([`Followers`]) whose
//! replica folds the database's log. A [`ReplicaRead`] carries the caller's bound or the writer's certified cut.
//! The reader's scope check reads the database's own log
//! ([`open_adapter_reader`]), so a process that seats no writer serves the same reads under
//! the same checks.

use rtdb_log::{PoolLog, log_error};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::DatabaseOpener;
use std::sync::{Arc, OnceLock};

use rtdb_database::{DatabaseHandle, ReplicaRead};
use crate::followers::{Followers, open_pool_follower};
use crate::membership::{MemberStatus, Membership};
use rtdb_database::serving::{AttachmentAccess, UnprovisionedAccess};
use crate::records::{NameRecord};
use crate::registers::Registers;

mod family;
mod placed;
pub use family::{FamilyMember, FamilyRoster};
pub use placed::{FollowerHome, attach_home_port, ensure_home_port};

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
    pub unprovisioned_access: UnprovisionedAccess,
    /// How a read follower process reaches home, `None` for a node, which dials home as a shard's writer and never as a follower.
    pub home: Option<Arc<dyn FollowerHome>>,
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
        let PoolReadsParts { cell, pool, registers, log, opener, max_followed, unprovisioned_access, home } = parts;
        let registers = registers.with_unprovisioned_access(unprovisioned_access);
        Self { cell, pool, registers, log, opener, followers: Followers::new(max_followed),
            home: home.map(OnceLock::from).unwrap_or_default() }
    }

    /// Gives these reads their route to home, once: a node (SHARD-v2 ix-interface 2) dials it as a pool member that names no shard,
    /// which home serves the follower calls alone.
    pub fn attach_home(&self, home: Arc<dyn FollowerHome>) { let _ = self.home.set(home); }

    pub fn pool(&self) -> &Pool { &self.pool }

    /// The database `name` serves in this pool, if `user` may reach it.
    pub async fn admit(&self, name: &str, user: Option<&str>) -> Result<(DatabaseId, AttachmentAccess)> {
        let unknown = || Anomaly::gone("The pool has no binding for this database");
        let db_id = self.registers.control_records().name(&self.pool, name).await?
            .and_then(|name| name.value.serving()).map(|db| DatabaseId::from(db.0))
            .ok_or_else(unknown)?;
        let access = self.attachment_access(Db(db_id.uuid())).await?;
        if !access.admits(user) {
            return Err(unknown());
        }
        Ok((db_id, access))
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
        handle.ensure_follower_runtime()?;
        // A handle opened before the database was sharded gains its port here, without being reopened.
        ensure_home_port(&handle, db_id, self.home.get());
        Ok(handle)
    }

    /// Principal grants apply only while the published database is placed in this pool.
    pub async fn attachment_access(&self, db: Db) -> Result<AttachmentAccess> {
        let records = self.registers.control_records();
        let Some(binding) = records.binding(&self.cell, db).await? else {
            return Ok(AttachmentAccess::default());
        };
        if binding.access.is_hidden() {
            return Ok(binding.access);
        }
        let bound = match binding.birth.name.as_deref() {
            Some(name) => records.name(&self.pool, name).await?.and_then(|name| NameRecord::serving(&name.value)) == Some(db),
            None => records.read_route(&self.cell, db).await?.is_some_and(|route| route.value.pool == self.pool),
        };
        Ok(if bound { binding.access } else { AttachmentAccess::default() })
    }
}

/// Follows `db_id` of `pool` for adapter reads from its current head in `log`, opened through `opener`, with the scope
/// check its reads run, and the port to home of a read follower ([`attach_home_port`]).
pub(crate) async fn open_adapter_reader(
    pool: &Pool, log: &PoolLog, opener: &DatabaseOpener, db_id: DatabaseId, home: Option<&Arc<dyn FollowerHome>>,
) -> Result<DatabaseHandle> {
    let followed = open_pool_follower(pool, log, opener, db_id).await?;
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
        log.scope.pool = self.records.log_pool(&pool).await?;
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

#[cfg(test)]
mod tests {
    use rtdb_database::ReadConsistency;
    use rtdb_store::register::RegisterStore;
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;
    use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};

    #[tokio::test]
    async fn pool_admission_hides_absent_unprovisioned_and_unauthorized_databases_equally() {
        use crate::records::NamedRecord;
        use rtdb_database::attached::TenantAccess;

        let host = HostedCell::new(Arc::new(|| Timestamp(10)));
        let scope = CellLogs::scope();
        let cell = Cell::new(scope.cell.as_str());
        let pool = Pool::new(scope.pool.to_string());
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let unprovisioned = Db(Uuid::from_u128(21));
        let provisioned = Db(Uuid::from_u128(22));
        records.create_named(&cell, unprovisioned, &NamedRecord::new("unprovisioned")).await.unwrap();
        records.create_named(&cell, provisioned, &NamedRecord {
            birth_access: Some(TenantAccess::for_principal("alice")),
            ..NamedRecord::new("provisioned")
        }).await.unwrap();
        for (name, db) in [("unprovisioned", unprovisioned), ("provisioned", provisioned)] {
            records.put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
        }
        let reads = PoolReads::new(PoolReadsParts {
            cell, pool, registers, log: host.logs().observer_pool(), opener: host.storage().clone(),
            max_followed: 1, unprovisioned_access: UnprovisionedAccess::Deny, home: None,
        });
        let absent = reads.admit("absent", Some("bob")).await.unwrap_err();
        assert!(absent.is_gone());
        assert_eq!(reads.admit("unprovisioned", Some("bob")).await.unwrap_err(), absent);
        assert_eq!(reads.admit("provisioned", Some("bob")).await.unwrap_err(), absent);
        assert_eq!(reads.admit("provisioned", Some("alice")).await.unwrap().0, DatabaseId::from(provisioned.0));
    }

    /// A home that no read of a database of one shard may dial.
    struct NoHome;

    impl FollowerHome for NoHome {
        fn port_of(&self, _: DatabaseId) -> Arc<dyn rtdb_shard::ShardPort> { panic!("a database with no placed shard asks for no port to home") }
    }

    #[tokio::test]
    async fn a_follower_of_a_database_of_one_shard_holds_no_port_to_home() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(12);
        cell.create(id).await;
        let pool = Pool::new(CellLogs::scope().pool.to_string());
        let log = cell.logs().observer_pool();
        let home: Arc<dyn FollowerHome> = Arc::new(NoHome);
        let reader = open_adapter_reader(&pool, &log, cell.storage(), DatabaseId::from(id), Some(&home)).await.unwrap();
        assert!(reader.follows());
        assert!(reader.home_port().is_none(), "N = 1: no port, and the stub home was never asked");
    }

    #[tokio::test]
    async fn bounded_pool_reads_share_a_never_placed_follower_without_a_home_port() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(14);
        cell.create(id).await;
        let _writer = cell.writer(id, 1).await;
        let scope = CellLogs::scope();
        let reads = PoolReads::new(PoolReadsParts {
            cell: Cell::new(scope.cell.as_str()),
            pool: Pool::new(scope.pool.to_string()),
            registers: Registers::new(RegisterStore::in_memory().space().clone()),
            log: cell.logs().observer_pool(),
            opener: cell.storage().clone(),
            max_followed: 2,
            unprovisioned_access: UnprovisionedAccess::Deny,
            home: Some(Arc::new(NoHome)),
        });
        let db_id = DatabaseId::from(id);
        let ReadConsistency::Bounded(read) = ReadConsistency::of(None, Some(0), None) else { unreachable!() };
        let (first, second) = tokio::try_join!(reads.reader(db_id, &read), reads.reader(db_id, &read)).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(first.follows());
        assert!(first.home_port().is_none());
        let first = first.follower_runtime().unwrap().unwrap();
        let second = second.follower_runtime().unwrap().unwrap();
        assert!(first.generation == second.generation);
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
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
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
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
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

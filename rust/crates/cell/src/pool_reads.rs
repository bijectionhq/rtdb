//! A pool member's reads of databases it may not write (Passive Object).
//!
//! A node and a follower serve a bounded pool read alike: the name resolves through the pool's `name/` binding, the
//! tenant's provisioned access admits the caller, and the read is served from a followed handle ([`Followers`]) whose
//! replica folds the database's log. Only a read bounded by its own cut ([`ReplicaRead`]) reaches a followed handle: a
//! linearizable read goes to the database's writer. Nothing here reads a seat: the reader's scope check reads the database's own log
//! ([`open_adapter_reader`]), so a process that seats no writer serves the same reads under
//! the same checks.

use rtdb_log::{PoolLog, log_error};
use crate::standing::{Standing, StandingScope};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::DatabaseOpener;
use std::sync::Arc;

use rtdb_database::{DatabaseHandle, ReplicaRead};
use crate::followers::Followers;
use rtdb_database::attached::TenantAccess;
use crate::records::{NameRecord};
use crate::registers::Registers;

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
}

pub struct PoolReads {
    cell: Cell,
    pool: Pool,
    registers: Registers,
    log: PoolLog,
    opener: DatabaseOpener,
    followers: Followers,
}

impl PoolReads {
    pub fn new(parts: PoolReadsParts) -> Self {
        let PoolReadsParts { cell, pool, registers, log, opener, max_followed } = parts;
        Self { cell, pool, registers, log, opener, followers: Followers::new(max_followed) }
    }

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
    /// followed databases. A linearizable read has no [`ReplicaRead`], so it never reaches a replica.
    pub async fn reader(&self, db_id: DatabaseId, _read: &ReplicaRead) -> Result<Arc<DatabaseHandle>> {
        self.followers.follow(db_id, || {
            open_adapter_reader(&self.pool, &self.log, &self.opener, db_id)
        }).await
    }

    /// The access a provisioned tenant database grants: `Hidden` once its name no longer serves it in this pool.
    pub async fn tenant_access(&self, db: Db) -> Result<Option<TenantAccess>> {
        let records = self.registers.control_records();
        let Some(named) = records.binding(&self.cell, db).await? else { return Ok(None); };
        let Some(provisioned) = named.provisioned else { return Ok(None); };
        let bound = records.name(&self.pool, &named.name).await?
            .and_then(|name| NameRecord::serving(&name.value)) == Some(db);
        Ok(Some(if bound { provisioned.access } else { TenantAccess::Hidden }))
    }
}

/// Follows `db_id` of `pool` for adapter reads from its current head in `log`, opened through `opener`, with the scope
/// check its reads run.
pub(crate) async fn open_adapter_reader(
    pool: &Pool, log: &PoolLog, opener: &DatabaseOpener, db_id: rtdb_value::coord::DatabaseId,
) -> Result<DatabaseHandle> {
    let db = Db(db_id.uuid());
    let read = log.database(db.0);
    let head = read.head().await.map_err(log_error)?;
    rtdb_log::checked_head(&read, &head.value)?;
    let control = rtdb_log::DatabaseLog::control_annex(&head).map_err(log_error)?;
    Standing::decode(&control)?.require_unquarantined(db)?;
    let buffers = opener.buffers();
    let database = opener.reader_at_head(read, head, buffers.object_store().as_ref(), None).await?;
    DatabaseHandle::follow_pool(Arc::new(database), Arc::new(StandingScope { pool: pool.clone(), log: log.database(db.0) })).await
}

#[cfg(test)]
mod tests {
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;
    use crate::test_support::{cell_logs::CellLogs, placed_cell::PlacedCell};

    #[tokio::test]
    async fn a_followed_reader_checks_its_scope_against_the_database_log_without_a_seat() {
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(11);
        cell.create(id).await;
        let pool = Pool::new(CellLogs::scope().pool.to_string());
        let log = cell.logs().observer_pool();
        let reader = open_adapter_reader(&pool, &log, cell.storage(), DatabaseId::from(id)).await.unwrap();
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

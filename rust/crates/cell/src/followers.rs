//! The databases a process follows for pool reads (Monitor Object).
//!
//! A pool read of a database this process does not write is served from a followed handle: a read-only seat whose
//! replica folds the database's log as it grows ([`crate::replica`]). `Followers` holds at most `capacity` of them,
//! opened on first read and kept while they are read; the least recently read is dropped first, which ends its replica.
//! One open runs per database at a time, and every concurrent reader of it waits on that open. A replica that ended
//! (its writer's segment was fenced by a successor, its database was parked when it opened, or it latched a log
//! regression) is dropped, and the next read follows the database afresh from its current head.

use std::sync::Arc;

use parking_lot::Mutex;
use rtdb_budget::lru::Lru;
use rtdb_database::DatabaseHandle;
use rtdb_log::{PoolLog, log_error};
use rtdb_cell_records::standing::Standing;
use rtdb_store::register::{Db, Pool};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use rtdb_writer::DatabaseOpener;
use tokio::sync::OnceCell;

type Slot = Arc<OnceCell<Arc<DatabaseHandle>>>;

pub struct Followers {
    followed: Mutex<Lru<DatabaseId, Slot>>,
}

impl Followers {
    /// Follows at most `capacity` databases at once.
    pub fn new(capacity: usize) -> Self {
        Self { followed: Mutex::new(Lru::new(capacity.max(1))) }
    }

    /// The followed handle of `db_id`, opened through `open` when this process does not follow it yet.
    pub async fn follow<F>(&self, db_id: DatabaseId, open: impl FnOnce() -> F) -> Result<Arc<DatabaseHandle>>
    where
        F: Future<Output = Result<DatabaseHandle>>,
    {
        let slot = self.slot(db_id);
        let handle = slot.get_or_try_init(|| async { open().await.map(Arc::new) }).await?;
        Ok(Arc::clone(handle))
    }

    /// Stops following `db_id`: its replica ends once the reads holding its handle finish.
    pub fn forget(&self, db_id: DatabaseId) {
        self.followed.lock().remove(&db_id);
    }

    fn slot(&self, db_id: DatabaseId) -> Slot {
        let mut followed = self.followed.lock();
        if let Some(slot) = followed.get_mut(&db_id) {
            let ended = slot.get().is_some_and(|handle| handle.follower_ended());
            if !ended {
                return Arc::clone(slot);
            }
        }
        let slot = Slot::default();
        followed.insert(db_id, Arc::clone(&slot), 1);
        slot
    }
}

/// The scope check of a followed reader of a database the reading process does not write: the pool the caller's
/// capability names, the head the database's own log reads now, the `Standing` its annex commits, and the writer epoch
/// it names. It reads only the database's log, never a seat, so a node and a follower check alike.
pub(crate) struct StandingScope {
    pub(crate) pool: rtdb_store::register::Pool,
    pub(crate) log: rtdb_log::DatabaseLog,
}

#[async_trait::async_trait]
impl rtdb_database::ReaderScope for StandingScope {
    async fn check(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        if pool.is_some_and(|pool| pool != self.pool.as_str()) {
            return Err(Anomaly::from_code(rtdb_writer::errors::WORKLOAD_GRANT, "The workload grant names a different writer pool"));
        }
        let observed = match self.log.observe_head().await {
            Ok(observed) => observed,
            Err(logkeeper_contract::Refusal::NotFound) => return Err(Anomaly::gone("The database does not exist")),
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        rtdb_log::checked_head(&self.log, &observed.head.value)?;
        self.log.require_not_moving(&observed.head).await.map_err(rtdb_log::log_error)?;
        if observed.head.pool != self.log.db.pool {
            return Err(rtdb_log::log_error(logkeeper_contract::Refusal::NotInScope));
        }
        if matches!(observed.head.value, logkeeper_contract::Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) {
            return Err(Anomaly::ended());
        }
        if matches!(observed.head.value, logkeeper_contract::Head::End { .. }) {
            return Err(Anomaly::gone("The database has ended"));
        }
        Standing::read_live(&self.log, &observed.head).await?.require_reader_scope(&self.log.db, observed.writer_epoch, writer_epoch)
    }
}

/// Opens a pool follower at the database's checked head, with the log-backed scope check for subsequent reads.
pub(crate) async fn open_pool_follower(
    pool: &Pool, log: &PoolLog, opener: &DatabaseOpener, db_id: DatabaseId,
) -> Result<DatabaseHandle> {
    let db = Db(db_id.uuid());
    let read = log.database(db.0);
    let head = read.head().await.map_err(log_error)?;
    if head.pool != read.db.pool { return Err(log_error(logkeeper_contract::Refusal::NotInScope)); }
    rtdb_log::checked_head(&read, &head.value)?;
    Standing::read_live(&read, &head).await?.require_unquarantined(db)?;
    let buffers = opener.buffers();
    let database = opener.reader_at_head(read, head, buffers.object_store().as_ref(), None).await?;
    let scope = Arc::new(StandingScope { pool: pool.clone(), log: log.database(db.0) });
    DatabaseHandle::follow_pool(Arc::new(database), scope).await
}

#[cfg(test)]
mod tests {
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;
    use crate::test_support::hosted_cell::HostedCell;

    #[tokio::test]
    async fn a_followed_database_is_opened_once_and_shared_by_its_readers() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(3);
        cell.create(id).await;
        let _writer = cell.writer(id, 1).await;
        let followers = Followers::new(4);
        let opens = std::sync::atomic::AtomicUsize::new(0);
        let (opens, cell) = (&opens, &cell);
        let open = move || async move {
            opens.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            DatabaseHandle::follow(std::sync::Arc::new(cell.reader(id).await)).await
        };
        let first = followers.follow(DatabaseId::from(id), open).await.unwrap();
        let second = followers.follow(DatabaseId::from(id), open).await.unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(opens.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(first.follows());
    }

    #[tokio::test]
    async fn the_least_recently_read_database_is_dropped_past_capacity() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let (one, two) = (Uuid::from_u128(4), Uuid::from_u128(5));
        cell.create(one).await;
        cell.create(two).await;
        let _first_writer = cell.writer(one, 1).await;
        let _second_writer = cell.writer(two, 1).await;
        let followers = Followers::new(1);
        let cell = &cell;
        let open = |id: Uuid| move || async move { DatabaseHandle::follow(std::sync::Arc::new(cell.reader(id).await)).await };
        let first = followers.follow(DatabaseId::from(one), open(one)).await.unwrap();
        followers.follow(DatabaseId::from(two), open(two)).await.unwrap();
        let reopened = followers.follow(DatabaseId::from(one), open(one)).await.unwrap();
        assert!(!Arc::ptr_eq(&first, &reopened), "past capacity the least recently read database was dropped and opened again");
    }
}

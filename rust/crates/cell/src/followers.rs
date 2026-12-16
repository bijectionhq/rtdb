//! The databases a process follows for pool reads (Monitor Object).
//!
//! A pool read of a database this process does not write is served from a followed handle: a read-only seat whose
//! replica folds the database's log as it grows ([`crate::replica`]). `Followers` holds at most `capacity` of them,
//! opened on first read and kept while they are read; the least recently read is dropped first, which ends its replica.
//! One open runs per database at a time, and every concurrent reader of it waits on that open. A replica that ended
//! (its writer's segment was fenced by a successor, its database was parked when it opened, or it latched a log
//! regression) is dropped, and the next read follows the database afresh from its current head.

use std::{collections::HashMap, sync::{Arc, Weak}};

use parking_lot::Mutex;
use rtdb_budget::lru::Lru;
use rtdb_database::DatabaseHandle;
use rtdb_log::{PoolLog, log_error};
use rtdb_cell_records::standing::Standing;
use rtdb_store::register::{Db, Pool};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use rtdb_writer::DatabaseOpener;
use tokio::sync::{OnceCell, Semaphore};

type Slot<T> = OnceCell<(Arc<DatabaseHandle>, T)>;

struct Cache<T> {
    ready: Lru<DatabaseId, Arc<Slot<T>>>,
    opening: HashMap<DatabaseId, Weak<Slot<T>>>,
}

/// The evidence captured with an open belongs to the same slot as its replica.
pub struct Followers<T = ()> {
    followed: Mutex<Cache<T>>,
    permits: Semaphore,
}

impl Followers {
    pub async fn follow<F>(&self, db_id: DatabaseId, open: impl FnOnce() -> F) -> Result<Arc<DatabaseHandle>>
    where F: Future<Output = Result<DatabaseHandle>> {
        self.follow_with(db_id, || async { Ok((open().await?, ())) }).await.map(|pair| pair.0)
    }
}

impl<T: Clone> Followers<T> {
    /// Bounds resident replicas and concurrent opens independently.
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.clamp(1, Semaphore::MAX_PERMITS);
        Self {
            followed: Mutex::new(Cache { ready: Lru::new(capacity), opening: HashMap::new() }),
            permits: Semaphore::new(capacity),
        }
    }

    pub(crate) async fn follow_with<F>(
        &self, db_id: DatabaseId, open: impl FnOnce() -> F,
    ) -> Result<(Arc<DatabaseHandle>, T)>
    where F: Future<Output = Result<(DatabaseHandle, T)>> {
        let existing = {
            let mut cache = self.followed.lock();
            if let Some(pair) = cache.resident(db_id) { return Ok(pair); }
            cache.opening.get(&db_id).and_then(Weak::upgrade)
        };
        let (slot, permit) = match existing {
            Some(slot) => (slot, None),
            None => {
                let permit = self.open_permit().await;
                let mut cache = self.followed.lock();
                if let Some(pair) = cache.resident(db_id) { return Ok(pair); }
                cache.opening.retain(|_, slot| slot.strong_count() > 0);
                if let Some(slot) = cache.opening.get(&db_id).and_then(Weak::upgrade) {
                    (slot, None)
                } else {
                    let slot = Arc::new(OnceCell::new());
                    cache.opening.insert(db_id, Arc::downgrade(&slot));
                    (slot, Some(permit))
                }
            }
        };
        let pair = slot.get_or_try_init(|| async {
            // A waiter can take over after a cancelled or failed initializer.
            let _permit = match permit {
                Some(permit) => permit,
                None => self.open_permit().await,
            };
            open().await.map(|(handle, evidence)| (Arc::new(handle), evidence))
        }).await?;
        let mut cache = self.followed.lock();
        if cache.opening.get(&db_id).is_some_and(|current| current.ptr_eq(&Arc::downgrade(&slot))) {
            cache.opening.remove(&db_id);
            if !pair.0.follower_ended() {
                cache.ready.insert(db_id, Arc::clone(&slot), 1);
            }
        }
        Ok(pair.clone())
    }

    async fn open_permit(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.permits.acquire().await.expect("the follower monitor owns its semaphore")
    }

    /// Stops following without allowing an earlier open to reinstall itself.
    pub fn forget(&self, db_id: DatabaseId) {
        let mut cache = self.followed.lock();
        cache.ready.remove(&db_id);
        cache.opening.remove(&db_id);
    }

    pub(crate) fn discard(&self, db_id: DatabaseId, handle: &Arc<DatabaseHandle>) {
        let mut cache = self.followed.lock();
        if cache.ready.get_mut(&db_id).and_then(|slot| slot.get()).is_some_and(|pair| Arc::ptr_eq(&pair.0, handle)) {
            cache.ready.remove(&db_id);
        }
    }

    /// Releases ended replicas even when their databases are never read again.
    pub fn active(&self) -> usize {
        let mut count = 0;
        self.followed.lock().ready.retain(|_, slot| {
            let live = slot.get().is_some_and(|pair| !pair.0.follower_ended());
            if live { count += 1; }
            live
        });
        count
    }
}

impl<T: Clone> Cache<T> {
    fn resident(&mut self, db_id: DatabaseId) -> Option<(Arc<DatabaseHandle>, T)> {
        let pair = self.ready.get_mut(&db_id)?.get()?;
        if !pair.0.follower_ended() { return Some(pair.clone()); }
        self.ready.remove(&db_id);
        None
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
        self.require_pool(pool)?;
        self.checked_head(writer_epoch).await.map(drop)
    }
}

impl StandingScope {
    pub(crate) fn require_pool(&self, pool: Option<&str>) -> Result<()> {
        if pool.is_some_and(|pool| pool != self.pool.as_str()) {
            return Err(Anomaly::from_code(rtdb_writer::errors::WORKLOAD_GRANT, "The workload grant names a different writer pool"));
        }
        Ok(())
    }

    pub(crate) async fn checked_head(&self, writer_epoch: u64) -> Result<logkeeper_contract::Versioned<logkeeper_contract::Head>> {
        let observed = match self.log.observe_head().await {
            Ok(observed) => observed,
            Err(logkeeper_contract::Refusal::NotFound) => return Err(Anomaly::gone("The database does not exist")),
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        rtdb_log::checked_head(&self.log, &observed.head.value)?;
        if observed.head.pool != self.log.db.pool {
            return Err(rtdb_log::log_error(logkeeper_contract::Refusal::NotInScope));
        }
        if matches!(observed.head.value, logkeeper_contract::Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) {
            return Err(Anomaly::ended());
        }
        if matches!(observed.head.value, logkeeper_contract::Head::End { .. }) {
            return Err(Anomaly::gone("The database has ended"));
        }
        // read_live checks the move fence on this exact head before decoding the annex.
        Standing::read_live(&self.log, &observed.head).await?.require_reader_scope(&self.log.db, observed.writer_epoch, writer_epoch)?;
        Ok(observed.head)
    }
}

/// Opens a pool follower at the database's checked head, with the log-backed scope check for subsequent reads.
pub(crate) async fn open_pool_follower(
    pool: &Pool, log: &PoolLog, opener: &DatabaseOpener, db_id: DatabaseId,
) -> Result<(DatabaseHandle, logkeeper_contract::HeadVersion)> {
    let db = Db(db_id.uuid());
    let read = log.database(db.0);
    let head = read.head().await.map_err(log_error)?;
    if head.pool != read.db.pool { return Err(log_error(logkeeper_contract::Refusal::NotInScope)); }
    rtdb_log::checked_head(&read, &head.value)?;
    Standing::read_live(&read, &head).await?.require_unquarantined(db)?;
    let version = head.version;
    let buffers = opener.buffers();
    let database = opener.reader_at_head(read, head, buffers.object_store().as_ref(), None).await?;
    let scope = Arc::new(StandingScope { pool: pool.clone(), log: log.database(db.0) });
    Ok((DatabaseHandle::follow_pool(Arc::new(database), scope).await?, version))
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
    async fn concurrent_parked_readers_share_one_open_without_retaining_the_ended_replica() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(6);
        cell.create(id).await;
        let followers = Followers::new(1);
        let gate = Semaphore::new(0);
        let open = || async {
            gate.acquire().await.unwrap().forget();
            DatabaseHandle::follow(Arc::new(cell.reader(id).await)).await
        };
        let mut first = Box::pin(followers.follow(DatabaseId::from(id), open));
        let mut second = Box::pin(followers.follow(DatabaseId::from(id), || async { panic!("duplicate open") }));
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(futures::poll!(second.as_mut()).is_pending());
        gate.add_permits(1);
        let (first, second) = tokio::try_join!(first, second).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(first.follower_ended());
        assert_eq!(followers.active(), 0);
        let weak = Arc::downgrade(&first);
        drop((first, second));
        assert!(weak.upgrade().is_none());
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

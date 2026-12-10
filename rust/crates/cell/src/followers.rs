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
use rtdb_value::{coord::DatabaseId, error::Result};
use tokio::sync::OnceCell;

use crate::database_handle::DatabaseHandle;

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

#[cfg(test)]
mod tests {
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;
    use crate::test_support::placed_cell::PlacedCell;

    #[tokio::test]
    async fn a_followed_database_is_opened_once_and_shared_by_its_readers() {
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(3);
        cell.create(id).await;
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
        let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
        let (one, two) = (Uuid::from_u128(4), Uuid::from_u128(5));
        cell.create(one).await;
        cell.create(two).await;
        let followers = Followers::new(1);
        let cell = &cell;
        let open = |id: Uuid| move || async move { DatabaseHandle::follow(std::sync::Arc::new(cell.reader(id).await)).await };
        let first = followers.follow(DatabaseId::from(one), open(one)).await.unwrap();
        followers.follow(DatabaseId::from(two), open(two)).await.unwrap();
        let reopened = followers.follow(DatabaseId::from(one), open(one)).await.unwrap();
        assert!(!Arc::ptr_eq(&first, &reopened), "past capacity the least recently read database was dropped and opened again");
    }
}

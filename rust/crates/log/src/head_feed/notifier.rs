use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex, OnceLock},
};

use logkeeper_contract::PoolId;
use rtdb_types::feed_key::FeedInterval;
use tokio::sync::watch;

pub trait NoticeRelay: Send + Sync {
    fn interest(&self, pool: &PoolId, shard: u8, watching: bool);
    fn publish_key(&self, pool: &PoolId, shard: u8, feed_key: &[u8], database: u128, wake_ranges: bool);
    fn publish_ranges(&self, pool: &PoolId, shard: u8);
}

#[derive(Default)]
pub struct FeedNotifier {
    listeners: Mutex<HashMap<(PoolId, u8), ShardListeners>>,
    relay: OnceLock<Arc<dyn NoticeRelay>>,
}

#[derive(Default)]
struct ShardListeners {
    ranges: HashMap<u64, (Arc<[FeedInterval]>, watch::Sender<()>)>,
    databases: HashMap<u128, HashMap<u64, watch::Sender<()>>>,
}

pub struct FeedListener {
    owner: Arc<FeedNotifier>,
    pool: PoolId,
    shards: Vec<u8>,
    database: Option<u128>,
    id: u64,
    wake: watch::Receiver<()>,
}

impl FeedNotifier {
    pub fn install_relay(&self, relay: Arc<dyn NoticeRelay>) {
        let listeners = self.listeners.lock().unwrap();
        if self.relay.set(Arc::clone(&relay)).is_ok() {
            for (pool, shard) in listeners.keys() {
                relay.interest(pool, *shard, true);
            }
        }
    }

    pub fn listen_ranges(self: &Arc<Self>, pool: &PoolId, ranges: Arc<[FeedInterval]>) -> FeedListener {
        let mut shards = BTreeSet::new();
        for range in ranges.iter() {
            let first = shard_of(&range.start);
            let last = match range.end.as_deref() {
                Some([first]) => first.checked_sub(1),
                Some(end) => end.first().copied(),
                None => Some(u8::MAX),
            };
            if let Some(last) = last { shards.extend(first..=last); }
        }
        self.listen(pool, shards.into_iter().collect(), Some(ranges), None)
    }

    pub fn listen_database(self: &Arc<Self>, pool: &PoolId, feed_key: &[u8], database: u128) -> FeedListener {
        self.listen(pool, vec![shard_of(feed_key)], None, Some(database))
    }

    fn listen(
        self: &Arc<Self>, pool: &PoolId, shards: Vec<u8>, ranges: Option<Arc<[FeedInterval]>>, database: Option<u128>,
    ) -> FeedListener {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (sender, wake) = watch::channel(());
        let mut listeners = self.listeners.lock().unwrap();
        for shard in &shards {
            let entry = listeners.entry((pool.clone(), *shard)).or_insert_with(|| {
                if let Some(relay) = self.relay.get() { relay.interest(pool, *shard, true); }
                ShardListeners::default()
            });
            if let Some(database) = database {
                entry.databases.entry(database).or_default().insert(id, sender.clone());
            } else if let Some(ranges) = &ranges {
                entry.ranges.insert(id, (Arc::clone(ranges), sender.clone()));
            }
        }
        FeedListener { owner: Arc::clone(self), pool: pool.clone(), shards, database, id, wake }
    }

    pub(crate) fn publish_key(&self, pool: &PoolId, feed_key: &[u8], database: u128, wake_ranges: bool) {
        let shard = shard_of(feed_key);
        if let Some(relay) = self.relay.get() {
            relay.publish_key(pool, shard, feed_key, database, wake_ranges);
        } else {
            self.wake_key(pool, shard, feed_key, database, wake_ranges);
        }
    }

    pub(super) fn publish_ranges(&self, pool: &PoolId, shard: u8) {
        if let Some(relay) = self.relay.get() {
            relay.publish_ranges(pool, shard);
        } else {
            self.wake_ranges(pool, shard);
        }
    }

    pub fn wake_key(&self, pool: &PoolId, shard: u8, key: &[u8], database: u128, wake_ranges: bool) {
        let held = self.listeners.lock().unwrap();
        let Some(listeners) = held.get(&(pool.clone(), shard)) else { return };
        if wake_ranges { listeners.wake_ranges(Some(key)); }
        for wake in listeners.databases.get(&database).into_iter().flat_map(|listeners| listeners.values()) {
            wake.send_replace(());
        }
    }

    pub fn wake_ranges(&self, pool: &PoolId, shard: u8) {
        if let Some(listeners) = self.listeners.lock().unwrap().get(&(pool.clone(), shard)) {
            listeners.wake_ranges(None);
        }
    }

    pub fn wake_shard(&self, pool: &PoolId, shard: u8) {
        let held = self.listeners.lock().unwrap();
        let Some(listeners) = held.get(&(pool.clone(), shard)) else { return };
        listeners.wake_ranges(None);
        for wake in listeners.databases.values().flat_map(|listeners| listeners.values()) {
            wake.send_replace(());
        }
    }
}

impl ShardListeners {
    fn wake_ranges(&self, key: Option<&[u8]>) {
        for (ranges, wake) in self.ranges.values() {
            if key.is_none_or(|key| ranges.iter().any(|range| range.contains(key))) {
                wake.send_replace(());
            }
        }
    }

}

fn shard_of(key: &[u8]) -> u8 { key.first().copied().unwrap_or_default() }

impl FeedListener {
    pub async fn changed(&mut self) {
        let _ = self.wake.changed().await;
    }
}

impl Drop for FeedListener {
    fn drop(&mut self) {
        let mut listeners = self.owner.listeners.lock().unwrap();
        for shard in &self.shards {
            let key = (self.pool.clone(), *shard);
            let Some(entry) = listeners.get_mut(&key) else { continue };
            if let Some(database) = self.database {
                if let Some(listening) = entry.databases.get_mut(&database) {
                    listening.remove(&self.id);
                    if listening.is_empty() { entry.databases.remove(&database); }
                }
            } else {
                entry.ranges.remove(&self.id);
            }
            if entry.ranges.is_empty() && entry.databases.is_empty() {
                listeners.remove(&key);
                if let Some(relay) = self.owner.relay.get() { relay.interest(&self.pool, *shard, false); }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn notices_wake_only_the_selected_database_and_feed_range() {
        let pool = PoolId::new("pool").unwrap();
        let source = Arc::new(FeedNotifier::default());
        let mut own = source.listen_database(&pool, b"aa", 1);
        let mut other = source.listen_database(&pool, b"aa", 2);
        let mut range = source.listen_ranges(&pool, Arc::from([FeedInterval { start: b"aa".to_vec(), end: Some(b"ab".to_vec()) }]));
        let mut outside = source.listen_ranges(&pool, Arc::from([FeedInterval { start: b"ab".to_vec(), end: Some(b"b".to_vec()) }]));
        source.wake_key(&pool, b'a', b"aa", 1, true);
        assert!(futures::poll!(Box::pin(own.changed())).is_ready());
        assert!(futures::poll!(Box::pin(range.changed())).is_ready());
        assert!(futures::poll!(Box::pin(other.changed())).is_pending());
        assert!(futures::poll!(Box::pin(outside.changed())).is_pending());
        source.wake_ranges(&pool, b'a');
        assert!(futures::poll!(Box::pin(own.changed())).is_pending());
        assert!(futures::poll!(Box::pin(other.changed())).is_pending());
        assert!(futures::poll!(Box::pin(range.changed())).is_ready());
        assert!(futures::poll!(Box::pin(outside.changed())).is_ready());
        drop((own, other, range, outside));
        assert!(source.listeners.lock().unwrap().is_empty());
    }
}

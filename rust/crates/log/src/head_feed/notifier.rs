use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex, OnceLock},
};

use logkeeper_contract::PoolId;
use crate::feed_key::FeedInterval;
use tokio::sync::watch;

use super::summary::SummaryCache;

mod ranges;
use ranges::RangeListeners;

pub trait NoticeRelay: Send + Sync {
    fn interest(&self, pool: &PoolId, shard: u8, watching: bool);
    fn publish_key(&self, pool: &PoolId, shard: u8, feed_key: &[u8], database: u128, wake_ranges: bool);
    fn publish_summary(&self, pool: &PoolId, shard: u8, keys: BTreeSet<Vec<u8>>);
}

#[derive(Default)]
pub struct FeedNotifier {
    listeners: Mutex<HashMap<(PoolId, u8), ShardListeners>>,
    relay: OnceLock<Arc<dyn NoticeRelay>>,
    pub(super) summaries: SummaryCache,
}

#[derive(Default)]
struct ShardListeners {
    ranges: RangeListeners,
    databases: HashMap<u128, HashMap<u64, watch::Sender<()>>>,
}

enum Selection {
    Ranges(Arc<[FeedInterval]>),
    Database(u128),
}

pub struct FeedListener {
    owner: Arc<FeedNotifier>,
    pool: PoolId,
    shards: Vec<u8>,
    selection: Selection,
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
        let shards = ranges.iter().flat_map(interval_shards).map(|root| root as u8).collect::<BTreeSet<_>>();
        self.listen(pool, shards.into_iter().collect(), Selection::Ranges(ranges))
    }

    pub fn listen_database(self: &Arc<Self>, pool: &PoolId, feed_key: &[u8], database: u128) -> FeedListener {
        self.listen(pool, vec![shard_of(feed_key)], Selection::Database(database))
    }

    fn listen(self: &Arc<Self>, pool: &PoolId, shards: Vec<u8>, selection: Selection) -> FeedListener {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (sender, wake) = watch::channel(());
        let mut listeners = self.listeners.lock().unwrap();
        for shard in &shards {
            let entry = listeners.entry((pool.clone(), *shard)).or_insert_with(|| {
                if let Some(relay) = self.relay.get() { relay.interest(pool, *shard, true); }
                ShardListeners::default()
            });
            match &selection {
                Selection::Database(database) => {
                    entry.databases.entry(*database).or_default().insert(id, sender.clone());
                }
                Selection::Ranges(ranges) => {
                    for (ordinal, range) in ranges.iter().enumerate() {
                        if interval_shards(range).contains(&u16::from(*shard)) {
                            entry.ranges.insert(id, ordinal, range, sender.clone());
                        }
                    }
                }
            }
        }
        FeedListener { owner: Arc::clone(self), pool: pool.clone(), shards, selection, id, wake }
    }

    pub(crate) fn publish_key(&self, pool: &PoolId, feed_key: &[u8], database: u128, wake_ranges: bool) {
        let shard = shard_of(feed_key);
        if let Some(relay) = self.relay.get() {
            relay.publish_key(pool, shard, feed_key, database, wake_ranges);
        } else {
            self.wake_key(pool, shard, feed_key, database, wake_ranges);
        }
    }

    pub(super) fn publish_summary(&self, pool: &PoolId, shard: u8, keys: BTreeSet<Vec<u8>>) {
        if let Some(relay) = self.relay.get() {
            self.summaries.invalidate(pool, shard);
            relay.publish_summary(pool, shard, keys);
        } else {
            self.wake_summary(pool, shard, keys.iter().map(Vec::as_slice));
        }
    }

    pub fn wake_key(&self, pool: &PoolId, shard: u8, key: &[u8], database: u128, wake_ranges: bool) {
        let held = self.listeners.lock().unwrap();
        let Some(listeners) = held.get(&(pool.clone(), shard)) else { return };
        if wake_ranges { listeners.ranges.wake([key]); }
        for wake in listeners.databases.get(&database).into_iter().flat_map(|listeners| listeners.values()) {
            wake.send_replace(());
        }
    }

    pub fn wake_summary<'a>(&self, pool: &PoolId, shard: u8, keys: impl IntoIterator<Item = &'a [u8]>) {
        self.summaries.invalidate(pool, shard);
        if let Some(listeners) = self.listeners.lock().unwrap().get(&(pool.clone(), shard)) {
            listeners.ranges.wake(keys);
        }
    }

    pub fn wake_shard(&self, pool: &PoolId, shard: u8) {
        self.summaries.invalidate(pool, shard);
        let held = self.listeners.lock().unwrap();
        let Some(listeners) = held.get(&(pool.clone(), shard)) else { return };
        listeners.ranges.wake_all();
        for wake in listeners.databases.values().flat_map(|listeners| listeners.values()) {
            wake.send_replace(());
        }
    }
}

fn shard_of(key: &[u8]) -> u8 { key.first().copied().unwrap_or_default() }

pub(super) fn interval_shards(range: &FeedInterval) -> std::ops::Range<u16> {
    let first = u16::from(shard_of(&range.start));
    let end = match range.end.as_deref() {
        Some([byte]) => u16::from(*byte),
        Some(end) => u16::from(shard_of(end)) + 1,
        None => 256,
    };
    first..end
}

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
            match &self.selection {
                Selection::Database(database) => {
                    if let Some(listening) = entry.databases.get_mut(database) {
                        listening.remove(&self.id);
                        if listening.is_empty() { entry.databases.remove(database); }
                    }
                }
                Selection::Ranges(ranges) => {
                    for (ordinal, range) in ranges.iter().enumerate() {
                        if interval_shards(range).contains(&u16::from(*shard)) {
                            entry.ranges.remove(self.id, ordinal, range);
                        }
                    }
                }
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
        source.wake_summary(&pool, b'a', [b"ab".as_slice()]);
        assert!(futures::poll!(Box::pin(own.changed())).is_pending());
        assert!(futures::poll!(Box::pin(other.changed())).is_pending());
        assert!(futures::poll!(Box::pin(range.changed())).is_pending());
        assert!(futures::poll!(Box::pin(outside.changed())).is_ready());
        drop((own, other, range, outside));
        assert!(source.listeners.lock().unwrap().is_empty());
    }
}

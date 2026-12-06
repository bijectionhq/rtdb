use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Arc, Mutex, OnceLock},
};

use logkeeper_contract::PoolId;
use crate::feed_key::FeedInterval;
use tokio::sync::watch;

use super::summary::SummaryCache;

mod ranges;
pub use ranges::IntervalIndex;
use ranges::RangeListeners;

pub trait NoticeRelay: Send + Sync {
    fn range_interest(&self, pool: &PoolId, range: &FeedInterval, watching: bool);
    fn database_interest(&self, pool: &PoolId, feed_key: &[u8], database: u128, watching: bool);
    fn publish_key(&self, pool: &PoolId, shard: u8, feed_key: &[u8], database: u128, wake_ranges: bool);
    fn publish_summary(&self, pool: &PoolId, shard: u8, keys: BTreeSet<Vec<u8>>);
}

#[derive(Default)]
pub struct FeedNotifier {
    state: Mutex<NotifierState>,
    relay: OnceLock<Arc<dyn NoticeRelay>>,
    pub(super) summaries: SummaryCache,
}

#[derive(Default)]
struct NotifierState {
    listeners: HashMap<(PoolId, u8), ShardListeners>,
    interest: HashMap<PoolId, PoolInterest>,
}

#[derive(Default)]
struct PoolInterest {
    ranges: BTreeMap<FeedInterval, usize>,
    databases: BTreeMap<(Vec<u8>, u128), usize>,
}

#[derive(Default)]
struct ShardListeners {
    ranges: RangeListeners,
    databases: HashMap<u128, HashMap<u64, watch::Sender<()>>>,
    database_keys: BTreeMap<(Vec<u8>, u128), usize>,
}

enum Selection {
    Ranges(Arc<[FeedInterval]>),
    Database { key: Vec<u8>, database: u128 },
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
        let state = self.state.lock().unwrap();
        if self.relay.set(Arc::clone(&relay)).is_ok() {
            for (pool, interest) in &state.interest {
                for range in interest.ranges.keys() {
                    relay.range_interest(pool, range, true);
                }
                for (feed_key, database) in interest.databases.keys() {
                    relay.database_interest(pool, feed_key, *database, true);
                }
            }
        }
    }

    pub fn listen_ranges(self: &Arc<Self>, pool: &PoolId, ranges: Arc<[FeedInterval]>) -> FeedListener {
        let shards = ranges.iter().filter(|range| range.valid())
            .flat_map(interval_shards).map(|root| root as u8).collect::<BTreeSet<_>>();
        self.listen(pool, shards.into_iter().collect(), Selection::Ranges(ranges))
    }

    pub fn listen_database(self: &Arc<Self>, pool: &PoolId, feed_key: &[u8], database: u128) -> FeedListener {
        self.listen(pool, vec![shard_of(feed_key)], Selection::Database { key: feed_key.to_vec(), database })
    }

    fn listen(self: &Arc<Self>, pool: &PoolId, shards: Vec<u8>, selection: Selection) -> FeedListener {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (sender, wake) = watch::channel(());
        let mut state = self.state.lock().unwrap();
        for shard in &shards {
            let entry = state.listeners.entry((pool.clone(), *shard)).or_default();
            match &selection {
                Selection::Database { key, database } => {
                    entry.databases.entry(*database).or_default().insert(id, sender.clone());
                    *entry.database_keys.entry((key.clone(), *database)).or_default() += 1;
                }
                Selection::Ranges(ranges) => {
                    for (ordinal, range) in ranges.iter().enumerate() {
                        if range.valid() && interval_shards(range).contains(&u16::from(*shard)) {
                            entry.ranges.insert(id, ordinal, range, sender.clone());
                        }
                    }
                }
            }
        }
        let interest = state.interest.entry(pool.clone()).or_default();
        match &selection {
            Selection::Database { key, database } => {
                let count = interest.databases.entry((key.clone(), *database)).or_default();
                *count += 1;
                if *count == 1 && let Some(relay) = self.relay.get() {
                    relay.database_interest(pool, key, *database, true);
                }
            }
            Selection::Ranges(ranges) => {
                for range in ranges.iter().filter(|range| range.valid()) {
                    let count = interest.ranges.entry(range.clone()).or_default();
                    *count += 1;
                    if *count == 1 && let Some(relay) = self.relay.get() {
                        relay.range_interest(pool, range, true);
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
        self.wake_summary(pool, shard, keys.iter().map(Vec::as_slice));
        if let Some(relay) = self.relay.get() {
            relay.publish_summary(pool, shard, keys);
        }
    }

    pub fn wake_key(&self, pool: &PoolId, shard: u8, key: &[u8], database: u128, wake_ranges: bool) {
        let held = self.state.lock().unwrap();
        let Some(listeners) = held.listeners.get(&(pool.clone(), shard)) else { return };
        if wake_ranges { listeners.ranges.wake([key]); }
        for wake in listeners.databases.get(&database).into_iter().flat_map(|listeners| listeners.values()) {
            wake.send_replace(());
        }
    }

    pub fn wake_summary<'a>(&self, pool: &PoolId, shard: u8, keys: impl IntoIterator<Item = &'a [u8]>) {
        self.summaries.invalidate(pool, shard);
        if let Some(listeners) = self.state.lock().unwrap().listeners.get(&(pool.clone(), shard)) {
            listeners.ranges.wake(keys);
        }
    }

    pub fn wake_interval(&self, pool: &PoolId, interval: &FeedInterval) {
        if !interval.valid() { return; }
        let shards = interval_shards(interval);
        for shard in shards.clone() {
            self.summaries.invalidate(pool, shard as u8);
        }
        let held = self.state.lock().unwrap();
        let lower = Included((interval.start.clone(), 0_u128));
        let upper = match &interval.end {
            Some(end) => Excluded((end.clone(), 0_u128)),
            None => Unbounded,
        };
        for shard in shards {
            let Some(listeners) = held.listeners.get(&(pool.clone(), shard as u8)) else { continue };
            listeners.ranges.wake_intersecting(interval);
            for &(_, database) in listeners.database_keys.range((lower.clone(), upper.clone())).map(|(key, _)| key) {
                for wake in listeners.databases.get(&database).into_iter().flat_map(|watchers| watchers.values()) {
                    wake.send_replace(());
                }
            }
        }
    }

    pub fn wake_shard(&self, pool: &PoolId, shard: u8) {
        self.summaries.invalidate(pool, shard);
        let held = self.state.lock().unwrap();
        let Some(listeners) = held.listeners.get(&(pool.clone(), shard)) else { return };
        listeners.ranges.wake_all();
        for wake in listeners.databases.values().flat_map(|listeners| listeners.values()) {
            wake.send_replace(());
        }
    }
}

fn shard_of(key: &[u8]) -> u8 { key.first().copied().unwrap_or_default() }

pub(super) fn interval_shards(range: &FeedInterval) -> std::ops::Range<u16> {
    range.root_shards()
}

impl FeedListener {
    pub async fn changed(&mut self) {
        let _ = self.wake.changed().await;
    }
}

impl Drop for FeedListener {
    fn drop(&mut self) {
        let mut state = self.owner.state.lock().unwrap();
        for shard in &self.shards {
            let key = (self.pool.clone(), *shard);
            let Some(entry) = state.listeners.get_mut(&key) else { continue };
            match &self.selection {
                Selection::Database { key: feed_key, database } => {
                    if let Some(listening) = entry.databases.get_mut(database) {
                        listening.remove(&self.id);
                        if listening.is_empty() { entry.databases.remove(database); }
                    }
                    let db_key = (feed_key.clone(), *database);
                    if let Some(count) = entry.database_keys.get_mut(&db_key) {
                        *count = count.saturating_sub(1);
                        if *count == 0 { entry.database_keys.remove(&db_key); }
                    }
                }
                Selection::Ranges(ranges) => {
                    for (ordinal, range) in ranges.iter().enumerate() {
                        if range.valid() && interval_shards(range).contains(&u16::from(*shard)) {
                            entry.ranges.remove(self.id, ordinal, range);
                        }
                    }
                }
            }
            if entry.ranges.is_empty() && entry.databases.is_empty() {
                state.listeners.remove(&key);
            }
        }
        if let Some(interest) = state.interest.get_mut(&self.pool) {
            match &self.selection {
                Selection::Database { key: feed_key, database } => {
                    let db_key = (feed_key.clone(), *database);
                    if let Some(count) = interest.databases.get_mut(&db_key) {
                        *count = count.saturating_sub(1);
                        if *count == 0 {
                            interest.databases.remove(&db_key);
                            if let Some(relay) = self.owner.relay.get() {
                                relay.database_interest(&self.pool, feed_key, *database, false);
                            }
                        }
                    }
                }
                Selection::Ranges(ranges) => {
                    for range in ranges.iter().filter(|range| range.valid()) {
                        if let Some(count) = interest.ranges.get_mut(range) {
                            *count = count.saturating_sub(1);
                            if *count == 0 {
                                interest.ranges.remove(range);
                                if let Some(relay) = self.owner.relay.get() {
                                    relay.range_interest(&self.pool, range, false);
                                }
                            }
                        }
                    }
                }
            }
            if interest.ranges.is_empty() && interest.databases.is_empty() {
                state.interest.remove(&self.pool);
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
        assert!(source.state.lock().unwrap().listeners.is_empty());
        assert!(source.state.lock().unwrap().interest.is_empty());
    }

    #[tokio::test]
    async fn wake_interval_wakes_only_intersecting_ranges_and_contained_databases() {
        let pool = PoolId::new("pool").unwrap();
        let source = Arc::new(FeedNotifier::default());
        let mut inside_db = source.listen_database(&pool, b"ab", 1);
        let mut boundary_db = source.listen_database(&pool, b"am", 2);
        let mut intersecting = source.listen_ranges(&pool, Arc::from([FeedInterval { start: b"a".to_vec(), end: Some(b"ac".to_vec()) }]));
        let mut disjoint = source.listen_ranges(&pool, Arc::from([FeedInterval { start: b"am".to_vec(), end: Some(b"b".to_vec()) }]));

        source.wake_interval(&pool, &FeedInterval { start: b"aa".to_vec(), end: Some(b"am".to_vec()) });
        assert!(futures::poll!(Box::pin(inside_db.changed())).is_ready());
        assert!(futures::poll!(Box::pin(intersecting.changed())).is_ready());
        assert!(futures::poll!(Box::pin(boundary_db.changed())).is_pending());
        assert!(futures::poll!(Box::pin(disjoint.changed())).is_pending());
    }

    #[test]
    fn relay_tracks_refcounted_range_and_database_interest_and_replays_on_install() {
        #[derive(Default)]
        struct LogRelay {
            ranges: Mutex<Vec<(FeedInterval, bool)>>,
            databases: Mutex<Vec<(Vec<u8>, u128, bool)>>,
        }
        impl NoticeRelay for LogRelay {
            fn range_interest(&self, _: &PoolId, range: &FeedInterval, watching: bool) {
                self.ranges.lock().unwrap().push((range.clone(), watching));
            }
            fn database_interest(&self, _: &PoolId, feed_key: &[u8], database: u128, watching: bool) {
                self.databases.lock().unwrap().push((feed_key.to_vec(), database, watching));
            }
            fn publish_key(&self, _: &PoolId, _: u8, _: &[u8], _: u128, _: bool) {}
            fn publish_summary(&self, _: &PoolId, _: u8, _: BTreeSet<Vec<u8>>) {}
        }

        let pool = PoolId::new("pool").unwrap();
        let source = Arc::new(FeedNotifier::default());
        let span = FeedInterval { start: b"aa".to_vec(), end: Some(b"ab".to_vec()) };
        let r1 = source.listen_ranges(&pool, Arc::from([span.clone()]));
        let d1 = source.listen_database(&pool, b"aa", 7);

        let relay = Arc::new(LogRelay::default());
        source.install_relay(relay.clone());
        assert_eq!(*relay.ranges.lock().unwrap(), vec![(span.clone(), true)]);
        assert_eq!(*relay.databases.lock().unwrap(), vec![(b"aa".to_vec(), 7, true)]);

        let r2 = source.listen_ranges(&pool, Arc::from([span.clone()]));
        let d2 = source.listen_database(&pool, b"aa", 7);
        assert_eq!(relay.ranges.lock().unwrap().len(), 1);
        assert_eq!(relay.databases.lock().unwrap().len(), 1);

        drop((r1, d1));
        assert_eq!(relay.ranges.lock().unwrap().len(), 1);
        assert_eq!(relay.databases.lock().unwrap().len(), 1);

        drop((r2, d2));
        assert_eq!(*relay.ranges.lock().unwrap(), vec![(span.clone(), true), (span, false)]);
        assert_eq!(*relay.databases.lock().unwrap(), vec![(b"aa".to_vec(), 7, true), (b"aa".to_vec(), 7, false)]);
    }
}

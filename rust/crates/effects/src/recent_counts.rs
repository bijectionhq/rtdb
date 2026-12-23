//! Counts keyed demand in a bounded window on the caller's monotonic clock.

use std::collections::BTreeMap;

const SECONDS: u64 = 60;
const KEYS: usize = 64;

#[derive(Debug)]
pub struct RecentCounts<K> {
    buckets: [Bucket<K>; SECONDS as usize],
}

#[derive(Debug)]
struct Bucket<K> {
    second: u64,
    total: u64,
    keys: BTreeMap<K, u64>,
}

impl<K> Default for Bucket<K> {
    fn default() -> Self {
        Self { second: 0, total: 0, keys: BTreeMap::new() }
    }
}

impl<K> Default for RecentCounts<K> {
    fn default() -> Self {
        Self { buckets: std::array::from_fn(|_| Bucket::default()) }
    }
}

pub struct ObservedCounts<K> {
    pub total: u64,
    pub heaviest: Vec<(K, u64)>,
}

impl<K: Ord + Copy> RecentCounts<K> {
    #[allow(clippy::indexing_slicing, reason = "A remainder is below `SECONDS`, the number of buckets.")]
    pub fn record(&mut self, second: u64, key: K, count: u64) {
        let bucket = &mut self.buckets[(second % SECONDS) as usize];
        if bucket.second != second {
            *bucket = Bucket { second, ..Bucket::default() };
        }
        bucket.total = bucket.total.saturating_add(count);
        if bucket.keys.len() == KEYS && !bucket.keys.contains_key(&key)
            && let Some((&lightest, _)) = bucket.keys.iter().min_by_key(|(_, count)| *count)
        {
            bucket.keys.remove(&lightest);
        }
        let entry = bucket.keys.entry(key).or_default();
        *entry = entry.saturating_add(count);
    }

    pub fn observe(&self, second: u64) -> ObservedCounts<K> {
        let mut total = 0u64;
        let mut keys = BTreeMap::<K, u64>::new();
        for bucket in self.buckets.iter().filter(|bucket| {
            bucket.second <= second && second - bucket.second < SECONDS
        }) {
            total = total.saturating_add(bucket.total);
            for (&key, &count) in &bucket.keys {
                let entry = keys.entry(key).or_default();
                *entry = entry.saturating_add(count);
            }
        }
        let mut heaviest: Vec<_> = keys.into_iter().collect();
        heaviest.sort_unstable_by(|(left, a), (right, b)| b.cmp(a).then_with(|| left.cmp(right)));
        heaviest.truncate(KEYS);
        ObservedCounts { total, heaviest }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_remain_exact_in_total_and_report_only_recent_heavy_keys() {
        let mut counts = RecentCounts::default();
        counts.record(3, 0, 100);
        for key in 1..KEYS * 2 {
            counts.record(3, key, 1);
        }
        counts.record(5, 0, 50);
        assert_eq!(counts.observe(62).total, 150 + (KEYS * 2 - 1) as u64);
        assert_eq!(counts.observe(62).heaviest[0], (0, 150));
        assert_eq!(counts.observe(63).heaviest, [(0, 50)]);
        assert_eq!(counts.observe(65).total, 0);
    }
}

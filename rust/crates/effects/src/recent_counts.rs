//! Counts keyed demand in a bounded window on the caller's monotonic clock.

use std::collections::BTreeMap;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window;
use window::SECONDS;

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
        let bucket = &mut self.buckets[window::slot(second)];
        let (reset, total) = window::advance(bucket.second, second, bucket.total, count);
        if reset {
            *bucket = Bucket { second, ..Bucket::default() };
        }
        bucket.total = total;
        if window::needs_victim(bucket.keys.len())
            && let Some(&lightest) = window::victim(bucket.keys.iter(), bucket.keys.contains_key(&key))
        {
            bucket.keys.remove(&lightest);
        }
        let entry = bucket.keys.entry(key).or_default();
        *entry = window::add(*entry, count);
    }

    pub fn observe(&self, second: u64) -> ObservedCounts<K> {
        let mut total = 0u64;
        let mut keys = BTreeMap::<K, u64>::new();
        for bucket in &self.buckets {
            let Some(sum) = window::contribute(bucket.second, second, total, bucket.total) else { continue; };
            total = sum;
            for (&key, &count) in &bucket.keys {
                let entry = keys.entry(key).or_default();
                *entry = window::add(*entry, count);
            }
        }
        let mut heaviest: Vec<_> = keys.into_iter().collect();
        heaviest.sort_unstable_by(|(left, a), (right, b)| window::demand_order(*a, *b).then_with(|| left.cmp(right)));
        window::retain_ranked(&mut heaviest);
        ObservedCounts { total, heaviest }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use window::KEYS;

    #[test]
    fn observation_clips_only_after_combining_live_slots() {
        let mut counts = RecentCounts::default();
        for key in 0..KEYS { counts.record(10, key, 5); }
        counts.record(11, KEYS, 3);
        counts.record(12, KEYS, 3);
        counts.record(13, KEYS + 1, u64::MAX);
        let observed = counts.observe(12);
        assert_eq!(observed.total, KEYS as u64 * 5 + 6);
        assert_eq!(observed.heaviest, std::iter::once((KEYS, 6))
            .chain((0..KEYS - 1).map(|key| (key, 5))).collect::<Vec<_>>());
        assert_eq!(counts.observe(70).heaviest, [(KEYS + 1, u64::MAX), (KEYS, 6)]);
        assert_eq!(counts.observe(70).total, u64::MAX);
    }

    #[test]
    fn a_full_turn_sums_live_seconds_across_the_physical_wrap() {
        let mut counts = RecentCounts::default();
        for second in 90..150 {
            counts.record(second, 1, second - 89);
        }
        assert_eq!(counts.observe(148).total, 1770);
        assert_eq!(counts.observe(149).total, 1830);
        assert_eq!(counts.observe(150).total, 1829);
        counts.record(150, 2, u64::MAX);
        assert_eq!(counts.observe(150).total, u64::MAX);
        assert_eq!(counts.observe(209).heaviest, [(2, u64::MAX)]);
        assert_eq!(counts.observe(210).total, 0);
    }

    #[test]
    fn a_reused_bucket_discards_its_old_keys_and_excludes_future_samples() {
        let mut counts = RecentCounts::default();
        counts.record(u64::MAX - 60, 1, 5);
        counts.record(u64::MAX - 59, 2, 7);
        assert_eq!(counts.observe(u64::MAX - 60).heaviest, [(1, 5)]);
        assert_eq!(counts.observe(u64::MAX - 1).total, 12);
        counts.record(u64::MAX, 3, 11);
        let observed = counts.observe(u64::MAX);
        assert_eq!(observed.total, 18);
        assert_eq!(observed.heaviest, [(3, 11), (2, 7)]);
    }

    #[test]
    fn repeating_a_second_saturates_but_reusing_its_slot_starts_over() {
        let mut counts = RecentCounts::default();
        counts.record(0, 7, u64::MAX - 3);
        counts.record(0, 8, 4);
        assert_eq!(counts.observe(0).total, u64::MAX);
        counts.record(60, 7, 9);
        counts.record(60, 7, 2);
        let observed = counts.observe(60);
        assert_eq!(observed.total, 11);
        assert_eq!(observed.heaviest, [(7, 11)]);
    }

    #[test]
    fn a_tie_across_seconds_keeps_the_smaller_keys_at_the_cut() {
        let mut counts = RecentCounts::default();
        for key in 1..=KEYS { counts.record(3, key, 5); }
        counts.record(4, 0, 5);
        counts.record(4, KEYS, 1);
        let observed = counts.observe(4);
        assert_eq!(observed.total, 5 * (KEYS as u64 + 1) + 1);
        let expected = std::iter::once((KEYS, 6)).chain((0..KEYS - 1).map(|key| (key, 5))).collect::<Vec<_>>();
        assert_eq!(observed.heaviest, expected);
    }

    #[test]
    fn a_miss_at_capacity_evicts_the_first_minimum_and_keeps_all_demand() {
        let mut counts = RecentCounts::default();
        for key in (0..KEYS).rev() {
            counts.record(3, key, if key == 2 || key == 7 { 1 } else { 4 });
        }
        counts.record(3, KEYS, 1);
        let observed = counts.observe(3);
        assert_eq!(observed.total, (KEYS as u64 - 2) * 4 + 3);
        assert_eq!(observed.heaviest.len(), KEYS);
        assert!(!observed.heaviest.iter().any(|&(key, _)| key == 2));
        assert_eq!(&observed.heaviest[KEYS - 2..], &[(7, 1), (KEYS, 1)]);
    }

    #[test]
    fn a_hit_at_capacity_keeps_all_keys_and_saturates_across_seconds() {
        let mut counts = RecentCounts::default();
        for key in 0..KEYS { counts.record(0, key, 1); }
        counts.record(0, 1, u64::MAX - 2);
        counts.record(1, 1, 2);
        let observed = counts.observe(1);
        assert_eq!(observed.total, u64::MAX);
        assert_eq!(observed.heaviest.len(), KEYS);
        assert_eq!(observed.heaviest[0], (1, u64::MAX));
        assert_eq!(observed.heaviest[1], (0, 1));
    }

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

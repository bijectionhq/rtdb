//! Linear hashing over copy-on-write ordered maps. A split touches one bucket,
//! so retaining a cut never forces a copy of the complete point index.
use super::{EventList, memory_step::{self, PointGrowth}};
use std::{collections::BTreeMap, sync::Arc};
use sha2::{Digest as _, Sha256};

#[path = "points_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod points_step;
use points_step as step;

type Bucket = BTreeMap<Vec<u8>, EventList>;

#[derive(Clone, Default)]
pub(super) struct Points {
    buckets: imbl::Vector<Arc<Bucket>>,
}

impl Points {
    fn bucket(&self, key: &[u8]) -> usize {
        let count = self.buckets.len();
        let hash = Sha256::digest(key);
        let mut word = [0; 8];
        word.copy_from_slice(&hash[..8]);
        step::bucket_of(u64::from_le_bytes(word) as usize, count, count.next_power_of_two())
    }

    pub(super) fn get(&self, key: &[u8]) -> Option<(&Vec<u8>, &EventList)> {
        self.buckets.get(self.bucket(key))?.get_key_value(key)
    }

    pub(super) fn insert(&mut self, key: Vec<u8>, events: EventList, rows: usize) {
        match memory_step::point_growth(rows, self.buckets.len()) {
            PointGrowth::First => self.buckets.push_back(Arc::default()),
            PointGrowth::Keep => {}
            PointGrowth::Split(next) => self.split(next),
        }
        let slot = self.bucket(&key);
        Arc::make_mut(&mut self.buckets[slot]).insert(key, events);
    }

    /// Opens bucket `next` and moves its keys out of the bucket that held them.
    fn split(&mut self, next: usize) {
        let split = step::split_from(next, (next + 1).next_power_of_two());
        self.buckets.push_back(Arc::default());
        let mut low = Bucket::new();
        let mut high = Bucket::new();
        for (key, value) in self.buckets[split].iter() {
            let target = match step::side_of(self.bucket(key), next) {
                step::Side::Moves => &mut high,
                step::Side::Stays => &mut low,
            };
            target.insert(key.clone(), value.clone());
        }
        self.buckets[split] = Arc::new(low);
        self.buckets[next] = Arc::new(high);
    }

    pub(super) fn remove(&mut self, key: &[u8]) {
        let slot = self.bucket(key);
        if let Some(bucket) = self.buckets.get_mut(slot) { Arc::make_mut(bucket).remove(key); }
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;

    #[test]
    fn independent_point_indexes_route_the_same_key_to_the_same_bucket() {
        let mut left = super::Points::default();
        let mut right = super::Points::default();
        for _ in 0..31 {
            left.buckets.push_back(Arc::default());
            right.buckets.push_back(Arc::default());
            for key in [b"".as_slice(), b"a", b"key"] {
                assert_eq!(left.bucket(key), right.bucket(key));
            }
        }
    }

    #[test]
    fn growth_needs_a_first_slot_and_splits_only_past_capacity() {
        use memory_step::{PointGrowth, point_growth};

        assert_eq!(point_growth(0, 0), PointGrowth::First);
        assert_eq!(point_growth(9, 0), PointGrowth::First);
        assert_eq!(point_growth(8, 1), PointGrowth::Keep);
        assert_eq!(point_growth(9, 1), PointGrowth::Split(1));
        let last = usize::MAX / 8;
        assert_eq!(point_growth(usize::MAX, last), PointGrowth::Split(last));
        assert_eq!(point_growth(usize::MAX, last + 1), PointGrowth::Keep);
        assert_eq!(point_growth(usize::MAX, usize::MAX), PointGrowth::Keep);
    }

    #[test]
    fn retained_points_and_ordered_scans_match_tree_after_splits_and_rollback() {
        let mut rows = RowMap::default();
        let mut reference = BTreeMap::<Vec<u8>, Vec<Event>>::new();
        let mut cuts = Vec::new();
        for at in 0..2048u64 {
            let n = (at * 113 % 521) as u16;
            let key = if n == 0 { vec![] } else { n.to_be_bytes().to_vec() };
            let from = (at % 9) as i64;
            let valid = ValidTime { from, to: Some(from + 4) };
            let operation = if at % 3 == 0 {
                EventOperation::Delete(BTreeSet::new())
            } else {
                EventOperation::Put(Row {
                    key: rtdb_typed_model::model::PrimaryKey { prefix: vec![], suffix: key.clone() }, units: BTreeSet::new(), valid,
                    expires: None, columns: BTreeMap::new(),
                })
            };
            let event = Event {
                version: VersionId { iid: [0; 16], system_from: 0, version: at, ordinal: 0 },
                owner: [0; 16], at, valid, operation,
            };
            reference.entry(key.clone()).or_default().push(event.clone());
            let mut events = rows.get(&key).cloned().unwrap_or_default();
            events.push(event);
            rows.insert(key, events);
            if at % 127 == 0 { cuts.push((rows.clone(), reference.clone())); }
        }
        cuts.push((rows, reference));
        for (mut rows, reference) in cuts.into_iter().rev() {
            assert!(rows.get(&[255]).is_none());
            for (key, history) in &reference {
                let events = rows.get(key).unwrap();
                assert!(events.ptr_eq(&rows[key]));
                for t in -1..14 {
                    let winner = |e: &Event| (e.version, matches!(e.operation, EventOperation::Put(_)));
                    assert_eq!(events.at(t).map(winner), history.iter().rev().find(|e| e.valid.contains(t)).map(winner));
                }
            }
            for p in 0..=254u8 {
                let actual = rows.range::<Vec<u8>, _>(vec![p]..vec![p + 1]).map(|(k, _)| k);
                assert!(actual.eq(reference.keys().filter(|k| k.starts_with(&[p]))));
            }
            let held = rows.clone();
            rows.purge(&[], 0);
            assert!(matches!(rows.get(&[]).unwrap()[0].operation, EventOperation::Delete(_)));
            assert!(rows.get(&[]).unwrap().ptr_eq(&rows[&Vec::new()]));
            assert!(!rows.get(&[]).unwrap().ptr_eq(held.get(&[]).unwrap()));
            for (key, history) in &reference {
                let index = history.len() - 1;
                let last = &history[index];
                if !matches!(last.operation, EventOperation::Put(_)) { continue; }
                rows.purge(key, index);
                let point = rows.get(key).unwrap();
                let scanned = rows.range::<Vec<u8>, _>(key.clone()..).next().unwrap();
                assert_eq!(scanned.0, key);
                assert!(point.ptr_eq(scanned.1));
                assert!(point.purged && scanned.1.purged);
                let winner = point.at(last.valid.from).unwrap();
                assert_eq!(winner.version, last.version);
                assert!(matches!(winner.operation, EventOperation::Erased));
                assert!(matches!(held[key][index].operation, EventOperation::Put(_)));
            }
        }
    }
}

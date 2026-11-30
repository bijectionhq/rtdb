use std::{cmp::Ordering, ops::Bound::{Excluded, Included, Unbounded}};

use imbl::{OrdMap, OrdSet};
use rtdb_types::{EntityId, Result, TableRef};

use super::{KeyRange, STORE_RELATION, STORE_SCHEMA};

pub fn store_key<'a>(table: &TableRef, id: &'a EntityId) -> Option<&'a [u8]> {
    match id {
        EntityId::Binary(key) if table.schema == STORE_SCHEMA && table.table == STORE_RELATION => Some(key),
        _ => None,
    }
}

#[derive(Clone)]
struct Positions {
    first: u64,
    later: OrdSet<u64>,
}

impl Positions {
    fn first_after(&self, after: u64) -> Option<u64> {
        if self.first > after {
            Some(self.first)
        } else {
            self.later.range((Excluded(after), Unbounded)).next().copied()
        }
    }
}

/// A derived index over retained Store effects, fed in commit order.
#[derive(Clone, Default)]
pub struct StoreWatchIndex(OrdMap<Vec<u8>, Positions>);

#[derive(Debug, PartialEq, Eq)]
pub struct StoreTouch {
    pub position: u64,
    pub matched_ranges: Vec<usize>,
}

impl StoreWatchIndex {
    pub fn record(&mut self, key: &[u8], position: u64) {
        if let Some(positions) = self.0.get_mut(key) {
            if position > positions.first {
                positions.later.insert(position);
            }
        } else {
            self.0.insert(key.to_vec(), Positions { first: position, later: OrdSet::new() });
        }
    }

    /// Drop a touch when its group leaves the retained prefix, oldest first.
    pub fn forget(&mut self, key: &[u8], position: u64) {
        if let Some(positions) = self.0.get_mut(key)
            && positions.first == position
        {
            if let Some(next) = positions.later.remove_min() {
                positions.first = next;
            } else {
                self.0.remove(key);
            }
        }
    }

    pub fn first_touch(&self, ranges: &[KeyRange], after: u64) -> Result<Option<StoreTouch>> {
        let mut first = None;
        for (ordinal, range) in ranges.iter().enumerate() {
            range.check()?;
            let mut in_range = None;
            for position in self.positions_in(range).filter_map(|positions| positions.first_after(after)) {
                in_range = Some(in_range.map_or(position, |previous: u64| previous.min(position)));
                if position == after.saturating_add(1) {
                    break;
                }
            }
            let Some(position) = in_range else { continue };
            let touch = first.get_or_insert_with(|| StoreTouch { position, matched_ranges: Vec::new() });
            match position.cmp(&touch.position) {
                Ordering::Less => {
                    touch.position = position;
                    touch.matched_ranges.clear();
                    touch.matched_ranges.push(ordinal);
                }
                Ordering::Equal => touch.matched_ranges.push(ordinal),
                Ordering::Greater => (),
            }
        }
        Ok(first)
    }

    fn positions_in(&self, range: &KeyRange) -> impl Iterator<Item = &Positions> {
        let end = range.end.as_deref().map_or(Unbounded, Excluded);
        self.0.range::<_, [u8]>((Included(range.start.as_slice()), end)).map(|(_, positions)| positions)
    }
}

#[cfg(test)]
mod tests {
    use super::{KeyRange, StoreTouch, StoreWatchIndex};

    #[test]
    fn store_watch_seeks_disjoint_ranges_and_returns_the_first_sparse_touch() {
        let mut index = StoreWatchIndex::default();
        for position in 1..=8_192u64 {
            let key = [b"noise/".as_slice(), &position.to_be_bytes()].concat();
            index.record(&key, position);
        }
        let range = |start: &[u8], end: &[u8]| KeyRange { start: start.to_vec(), end: Some(end.to_vec()) };
        let disjoint = range(b"a", b"noise/");
        let low = range(b"low/", b"low0");
        let high = KeyRange { start: b"z".to_vec(), end: None };
        assert_eq!(index.positions_in(&disjoint).count(), 0);
        assert_eq!(index.first_touch(&[disjoint], 0).unwrap(), None);

        index.record(b"z", 9_000);
        index.record(b"low/1", 10_000);
        index.record(b"low0", 11_000);
        index.record(b"z", 12_000);
        assert_eq!(index.positions_in(&low).count(), 1);
        assert_eq!(index.positions_in(&high).count(), 1);
        let watched = [low, high];
        assert_eq!(index.first_touch(&watched, 0).unwrap(), Some(StoreTouch { position: 9_000, matched_ranges: vec![1] }));
        assert_eq!(index.first_touch(&watched, 9_000).unwrap(), Some(StoreTouch { position: 10_000, matched_ranges: vec![0] }));
        assert_eq!(index.first_touch(&watched, 10_000).unwrap(), Some(StoreTouch { position: 12_000, matched_ranges: vec![1] }));
        assert_eq!(index.first_touch(&watched, 12_000).unwrap(), None);
    }

    #[test]
    fn store_watch_reports_all_original_range_ordinals_at_the_first_commit() {
        let mut index = StoreWatchIndex::default();
        index.record(b"b", 8);
        index.record(b"d", 8);
        index.record(b"a", 9);
        index.record(b"c", 10);
        let range = |start: u8, end: u8| KeyRange { start: vec![start], end: Some(vec![end]) };
        let watched = [range(b'a', b'b'), range(b'b', b'd'), range(b'b', b'd'), range(b'd', b'e')];
        assert_eq!(index.first_touch(&watched, 7).unwrap(), Some(StoreTouch { position: 8, matched_ranges: vec![1, 2, 3] }));
        assert_eq!(index.first_touch(&watched, 8).unwrap(), Some(StoreTouch { position: 9, matched_ranges: vec![0] }));
        assert_eq!(index.first_touch(&watched, 9).unwrap(), Some(StoreTouch { position: 10, matched_ranges: vec![1, 2] }));
    }

    #[test]
    fn store_watch_trim_keeps_later_touches_and_isolated_snapshots() {
        let mut index = StoreWatchIndex::default();
        index.record(b"a", 5);
        index.record(b"a", 5);
        index.record(b"a", 8);
        index.record(b"b", 9);
        let retained = index.clone();
        let range = KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) };
        assert_eq!(index.first_touch(std::slice::from_ref(&range), 5).unwrap().map(|touch| touch.position), Some(8));
        index.forget(b"a", 5);
        index.forget(b"a", 5);
        assert_eq!(index.first_touch(std::slice::from_ref(&range), 0).unwrap().map(|touch| touch.position), Some(8));
        index.forget(b"a", 8);
        assert_eq!(index.positions_in(&range).count(), 0);
        assert_eq!(index.first_touch(std::slice::from_ref(&range), 8).unwrap(), None);
        assert_eq!(retained.first_touch(&[range], 0).unwrap().map(|touch| touch.position), Some(5));
    }
}

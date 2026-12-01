use std::ops::Bound::{Excluded, Included, Unbounded};

use imbl::{OrdMap, OrdSet};
use rtdb_types::{EntityId, Result, TableRef, rtdb_v1::MAIN_BRANCH};

use super::{KeyRange, effect_key};
pub use effect_key::StoreEffectScope;

mod decision;
mod key_index;
mod positions;
mod scan;
pub use decision::StoreTouch;
use key_index::KeyPositions;
use positions::{LaterPositions, Positions};

pub fn store_key<'a>(scope: StoreEffectScope<'_>, table: &TableRef, id: &'a EntityId) -> Option<&'a [u8]> {
    let key = match id {
        EntityId::Binary(key) => Some(key.as_slice()),
        _ => None,
    };
    effect_key::select(scope, MAIN_BRANCH, &table.schema, &table.table, key)
}

impl LaterPositions for OrdSet<u64> {
    fn empty() -> Self { OrdSet::new() }

    fn add(&mut self, position: u64) { self.insert(position); }

    fn discard(&mut self, position: u64) { self.remove(&position); }

    fn take_minimum(&mut self) -> Option<u64> { self.remove_min() }

    fn successor(&self, after: u64) -> Option<u64> {
        self.range((Excluded(after), Unbounded)).next().copied()
    }
}

impl KeyPositions<OrdSet<u64>> for OrdMap<Vec<u8>, Positions<OrdSet<u64>>> {
    fn positions_mut<'a>(&'a mut self, key: &[u8]) -> Option<&'a mut Positions<OrdSet<u64>>> {
        self.get_mut(key)
    }

    fn insert_key(&mut self, key: &[u8], positions: Positions<OrdSet<u64>>) {
        self.insert(key.to_vec(), positions);
    }

    fn remove_key(&mut self, key: &[u8]) {
        self.remove(key);
    }
}

/// A derived index over retained Store effects, fed in commit order.
#[derive(Clone, Default)]
pub struct StoreWatchIndex(OrdMap<Vec<u8>, Positions<OrdSet<u64>>>);

impl StoreWatchIndex {
    pub fn record(&mut self, key: &[u8], position: u64) {
        key_index::record(&mut self.0, key, position);
    }

    /// Drop a touch when its group leaves the retained prefix.
    pub fn forget(&mut self, key: &[u8], position: u64) {
        key_index::forget(&mut self.0, key, position);
    }

    pub fn record_group<'a>(&mut self, keys: impl Iterator<Item = &'a [u8]>, position: u64) {
        key_index::apply_group(&mut self.0, keys, position, true);
    }

    pub fn forget_group<'a>(&mut self, keys: impl Iterator<Item = &'a [u8]>, position: u64) {
        key_index::apply_group(&mut self.0, keys, position, false);
    }

    pub fn first_touch(&self, ranges: &[KeyRange], after: u64) -> Result<Option<StoreTouch>> {
        scan::first_across_ranges(ranges.iter().map(|range| {
            range.check()?;
            let candidates = self.positions_in(range).filter_map(|positions| positions.first_after(after));
            Ok(scan::first_in_range(candidates, after))
        }))
    }

    fn positions_in(&self, range: &KeyRange) -> impl Iterator<Item = &Positions<OrdSet<u64>>> {
        let end = range.end.as_deref().map_or(Unbounded, Excluded);
        self.0.range::<_, [u8]>((Included(range.start.as_slice()), end)).map(|(_, positions)| positions)
    }
}

#[cfg(test)]
mod tests {
    use super::{EntityId, KeyRange, StoreEffectScope, StoreTouch, StoreWatchIndex, TableRef, store_key};

    #[test]
    fn watch_group_projects_only_binary_store_effects_visible_on_main() {
        let table = super::super::store_table();
        let id = EntityId::Binary(vec![0, 255, 0]);
        let expected = Some(b"\x00\xff\x00".as_slice());
        assert_eq!(store_key(StoreEffectScope::Write("main"), &table, &id), expected);
        assert_eq!(store_key(StoreEffectScope::Erase(Some("main")), &table, &id), expected);
        assert_eq!(store_key(StoreEffectScope::Erase(None), &table, &id), expected);
        assert_eq!(store_key(StoreEffectScope::Write("branch"), &table, &id), None);
        assert_eq!(store_key(StoreEffectScope::Erase(Some("branch")), &table, &id), None);
        assert_eq!(store_key(StoreEffectScope::Erase(None), &TableRef::new("other", "entries"), &id), None);
        assert_eq!(store_key(StoreEffectScope::Write("main"), &table, &EntityId::Integer(1)), None);
    }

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
    fn store_watch_validates_later_ranges_after_a_touch_at_the_next_position() {
        let mut index = StoreWatchIndex::default();
        index.record(b"a", 8);
        let first = KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) };
        let invalid = KeyRange { start: b"b".to_vec(), end: Some(b"b".to_vec()) };
        assert_eq!(index.first_touch(&[first, invalid], 7).unwrap_err().code, "rtdb.store/empty-range");
    }

    #[test]
    fn store_watch_update_preserves_exact_positions_for_one_key() {
        let mut index = StoreWatchIndex::default();
        index.record(b"a", 12);
        index.record(b"a", 7);
        index.record(b"a", 13);
        index.record(b"a", 12);
        index.record(b"b", 12);
        let previous = index.clone();
        let range = [KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) }];
        assert_eq!(index.first_touch(&range, 0).unwrap().map(|touch| touch.position), Some(7));
        index.forget(b"a", 12);
        assert_eq!(index.first_touch(&range, 7).unwrap().map(|touch| touch.position), Some(13));
        assert_eq!(previous.first_touch(&range, 7).unwrap().map(|touch| touch.position), Some(12));
        index.forget(b"a", 7);
        assert_eq!(index.first_touch(&range, 0).unwrap().map(|touch| touch.position), Some(13));
        index.forget(b"a", 13);
        assert_eq!(index.positions_in(&range[0]).count(), 0);
        let neighbor = [KeyRange { start: b"b".to_vec(), end: Some(b"c".to_vec()) }];
        assert_eq!(index.first_touch(&neighbor, 0).unwrap().map(|touch| touch.position), Some(12));
    }

    #[test]
    fn store_watch_retires_all_group_keys_without_removing_later_or_unmatched_touches() {
        let mut index = StoreWatchIndex::default();
        let group = [b"a".as_slice(), b"b".as_slice(), b"a".as_slice()];
        index.record_group(group.into_iter(), 11);
        index.record(b"c", 11);
        index.record_group(group.into_iter(), 12);
        index.forget_group(group.into_iter(), 11);

        let first = KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) };
        let second = KeyRange { start: b"b".to_vec(), end: Some(b"c".to_vec()) };
        let outside = KeyRange { start: b"c".to_vec(), end: Some(b"d".to_vec()) };
        assert_eq!(index.first_touch(&[first, second], 0).unwrap(), Some(StoreTouch { position: 12, matched_ranges: vec![0, 1] }));
        assert_eq!(index.first_touch(&[outside], 0).unwrap(), Some(StoreTouch { position: 11, matched_ranges: vec![0] }));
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

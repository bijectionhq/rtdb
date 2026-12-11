use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, BinaryHeap, btree_map::{Entry, Range}},
    ops::Bound,
};

use rtdb_value::{
    cell::PLACE_CELLS,
    error::{Anomaly, IncorrectKind, Kind, Result},
};

use crate::{interest::Selection, model::{MAX_KEY_BYTES, TableName}, submit::reaction::KeyHashRange};

/// One keyed feed over a table and an exact logical place.
pub struct KeyedSelection {
    rows: Selection,
    range: KeyHashRange,
}

impl KeyedSelection {
    pub fn row_id(table: TableName, place: Vec<u8>, range: KeyHashRange, ids_only: bool) -> Result<Self> {
        if place.is_empty() || place.len() > MAX_KEY_BYTES {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A keyed feed requires an exact typed place"));
        }
        let rows = Selection { table, places: BTreeSet::from([place]), families: BTreeSet::new(), filter: None, ids_only };
        Ok(Self { rows, range })
    }

    pub fn rows(&self) -> &Selection { &self.rows }

    pub fn place(&self) -> &[u8] { self.rows.places.first().expect("a keyed feed names one place") }

    pub fn range(&self) -> KeyHashRange { self.range }
}

/// An owner's payload-free postings for one key in one table and logical place.
/// A point is stored at each of its nine radix-16 prefixes, in original receipt order.
pub struct HashRangeIndex<P> {
    postings: BTreeMap<Prefix, BTreeMap<P, usize>>,
}

impl<P> Default for HashRangeIndex<P> {
    fn default() -> Self { Self { postings: BTreeMap::new() } }
}

impl<P: Copy + Ord> HashRangeIndex<P> {
    pub fn insert(&mut self, hash: u32, position: P) {
        for prefix in Prefix::of(hash) {
            *self.postings.entry(prefix).or_default().entry(position).or_default() += 1;
        }
    }

    pub fn remove(&mut self, hash: u32, position: P) {
        for prefix in Prefix::of(hash) {
            let Entry::Occupied(mut postings) = self.postings.entry(prefix) else { continue; };
            if let Entry::Occupied(mut count) = postings.get_mut().entry(position) {
                *count.get_mut() -= 1;
                if *count.get() == 0 { count.remove(); }
            }
            if postings.get().is_empty() { postings.remove(); }
        }
    }

    pub fn is_empty(&self) -> bool { self.postings.is_empty() }

    /// Seek into the original receipt order at each prefix in the disjoint range cover.
    /// The iterator advances posting lists only as their receipts are taken.
    pub fn read(&self, range: KeyHashRange, after: Bound<P>, through: P) -> impl Iterator<Item = P> + '_ {
        let streams = if matches!(after, Bound::Included(at) | Bound::Excluded(at) if at > through) {
            Vec::new()
        } else {
            Prefix::cover(range)
                .filter_map(|prefix| self.postings.get(&prefix))
                .map(|postings| postings.range((after, Bound::Included(through))))
                .collect()
        };
        PostingMerge::new(streams)
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Prefix {
    start: u32,
    suffix_bits: u32,
}

impl Prefix {
    fn of(hash: u32) -> impl Iterator<Item = Self> {
        (0..=u32::BITS).step_by(4).map(move |suffix_bits| Self {
            start: ((u64::from(hash) >> suffix_bits) << suffix_bits) as u32,
            suffix_bits,
        })
    }

    fn cover(range: KeyHashRange) -> impl Iterator<Item = Self> {
        let mut start = u64::from(range.start());
        std::iter::from_fn(move || {
            if start == range.end() { return None; }
            let aligned = start.trailing_zeros().min(PLACE_CELLS.ilog2());
            let fits = (range.end() - start).ilog2();
            let suffix_bits = (aligned.min(fits) / 4) * 4;
            let prefix = Self { start: start as u32, suffix_bits };
            start += 1 << suffix_bits;
            Some(prefix)
        })
    }
}

struct PostingMerge<'a, P> {
    streams: Vec<Range<'a, P, usize>>,
    next: BinaryHeap<Reverse<(P, usize)>>,
    delivered: Option<P>,
}

impl<'a, P: Copy + Ord> PostingMerge<'a, P> {
    fn new(mut streams: Vec<Range<'a, P, usize>>) -> Self {
        let next = streams.iter_mut().enumerate()
            .filter_map(|(stream, positions)| Some(Reverse((*positions.next()?.0, stream))))
            .collect();
        Self { streams, next, delivered: None }
    }
}

impl<P: Copy + Ord> Iterator for PostingMerge<'_, P> {
    type Item = P;

    fn next(&mut self) -> Option<P> {
        while let Some(Reverse((position, stream))) = self.next.pop() {
            if let Some((next, _)) = self.streams[stream].next() {
                self.next.push(Reverse((*next, stream)));
            }
            if self.delivered != Some(position) {
                self.delivered = Some(position);
                return Some(position);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_postings_seek_both_bounds_and_merge_in_receipt_order() {
        let mut index = HashRangeIndex::default();
        for (hash, receipt) in [(0, 0), (19, 1), (255, 2), (1, 3), (16, 3), (15, 4), (256, 5), (18, 6), (19, 7)] {
            index.insert(hash, receipt);
        }
        let range = KeyHashRange::new(1, 255).unwrap();
        assert_eq!(index.read(range, Bound::Excluded(1), 6).collect::<Vec<_>>(), [3, 4, 6]);
        assert_eq!(index.read(range, Bound::Included(1), 6).collect::<Vec<_>>(), [1, 3, 4, 6]);
        assert_eq!(index.read(range, Bound::Excluded(10), 8).next(), None);
        index.remove(1, 3);
        assert_eq!(index.read(range, Bound::Excluded(1), 6).collect::<Vec<_>>(), [3, 4, 6]);
        index.remove(16, 3);
        assert_eq!(index.read(range, Bound::Excluded(1), 6).collect::<Vec<_>>(), [4, 6]);
    }

    #[test]
    fn hash_postings_cover_the_first_and_last_coordinates() {
        let mut index = HashRangeIndex::default();
        index.insert(u32::MAX, 1);
        index.insert(0, 2);
        let full = KeyHashRange::new(0, PLACE_CELLS).unwrap();
        let last = KeyHashRange::new(u32::MAX, PLACE_CELLS).unwrap();
        assert_eq!(index.read(full, Bound::Unbounded, 4).collect::<Vec<_>>(), [1, 2]);
        assert_eq!(index.read(last, Bound::Unbounded, 4).collect::<Vec<_>>(), [1]);
        index.remove(u32::MAX, 1);
        index.remove(0, 2);
        assert!(index.is_empty());
    }
}

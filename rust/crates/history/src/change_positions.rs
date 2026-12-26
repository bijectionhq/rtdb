//! Payload-free range postings in original change receipt order.

use std::{cmp::Reverse, collections::BinaryHeap, ops::Bound};

use imbl::OrdMap;
use rtdb_domain::cell::KeyHashRange;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefix;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod positions_step;

use prefix::Prefix;

/// An owner's payload-free postings for one key in one table and logical place.
/// A point is stored at each of its nine radix-16 prefixes, in original receipt order.
#[derive(Clone, Debug)]
pub struct HashRangeIndex<P: Copy + Ord> {
    postings: OrdMap<Prefix, OrdMap<P, usize>>,
}

impl<P: Copy + Ord> Default for HashRangeIndex<P> {
    fn default() -> Self { Self { postings: OrdMap::new() } }
}

impl<P: Copy + Ord> HashRangeIndex<P> {
    pub fn insert(&mut self, hash: u32, position: P) {
        for prefix in Prefix::of(hash) {
            let count = self.postings.entry(prefix).or_default().entry(position).or_default();
            *count = positions_step::posted(*count);
        }
    }

    pub fn remove(&mut self, hash: u32, position: P) {
        for prefix in Prefix::of(hash) {
            let Some(postings) = self.postings.get_mut(&prefix) else { continue; };
            if let Some(count) = postings.get_mut(&position) {
                match positions_step::remaining(*count) {
                    Some(left) => *count = left,
                    None => { postings.remove(&position); }
                }
            }
            if postings.is_empty() { self.postings.remove(&prefix); }
        }
    }

    pub fn is_empty(&self) -> bool { self.postings.is_empty() }

    /// Seek into the original receipt order at each prefix in the disjoint range cover.
    /// The iterator advances posting lists only as their receipts are taken.
    pub fn read(&self, range: KeyHashRange, after: Bound<P>, through: P) -> impl Iterator<Item = P> + '_ {
        self.read_windows([(range, after)], through)
    }

    /// Merge the windows of a lane whose hash ranges have independent consumed frontiers.
    pub fn read_windows(
        &self, windows: impl IntoIterator<Item = (KeyHashRange, Bound<P>)>, through: P,
    ) -> impl Iterator<Item = P> + '_ {
        let mut streams = Vec::new();
        for (range, after) in windows {
            if is_passed(after, through) { continue; }
            streams.extend(Prefix::cover(range)
                .filter_map(|prefix| self.postings.get(&prefix))
                .map(|postings| postings.range((after, Bound::Included(through))).map(|(position, _)| *position)));
        }
        PostingMerge::new(streams)
    }

    /// A lane's latest unconsumed receipt that `counts`, with one back seek per covered prefix. Only receipts above the
    /// newest one found so far are looked at.
    pub fn newest_in_windows(
        &self, windows: impl IntoIterator<Item = (KeyHashRange, Bound<P>)>, through: P, counts: impl Fn(P) -> bool,
    ) -> Option<P> {
        let mut newest: Option<P> = None;
        for (range, after) in windows {
            if is_passed(after, through) { continue; }
            let bounds = (after, Bound::Included(through));
            for postings in Prefix::cover(range).filter_map(|prefix| self.postings.get(&prefix)) {
                let later = postings.range(bounds).rev().map(|(position, _)| *position)
                    .take_while(|position| newest.is_none_or(|newest| *position > newest))
                    .find(|position| counts(*position));
                newest = positions_step::newer(later, newest);
            }
        }
        newest
    }
}

/// Whether a window begins past `through`, so that it holds no receipt to read.
fn is_passed<P: Ord>(after: Bound<P>, through: P) -> bool {
    let start = match after {
        Bound::Included(at) | Bound::Excluded(at) => Some(at),
        Bound::Unbounded => None,
    };
    positions_step::passed(start.map(|at| at > through))
}

impl Prefix {
    fn of(hash: u32) -> impl Iterator<Item = Self> {
        (0..positions_step::levels()).map(move |level| {
            let (start, suffix_bits) = positions_step::prefix_at(hash, level);
            Self { start, suffix_bits }
        })
    }

    fn cover(range: KeyHashRange) -> impl Iterator<Item = Self> {
        let mut start = u64::from(range.start());
        std::iter::from_fn(move || {
            let (prefix, next) = Prefix::widest(start, range.end())?;
            start = next;
            Some(prefix)
        })
    }
}

struct PostingMerge<I, P> {
    streams: Vec<I>,
    next: BinaryHeap<Reverse<(P, usize)>>,
    delivered: Option<P>,
}

impl<I: Iterator<Item = P>, P: Copy + Ord> PostingMerge<I, P> {
    fn new(mut streams: Vec<I>) -> Self {
        let next = streams.iter_mut().enumerate()
            .filter_map(|(stream, positions)| Some(Reverse((positions.next()?, stream))))
            .collect();
        Self { streams, next, delivered: None }
    }
}

impl<I: Iterator<Item = P>, P: Copy + Ord> Iterator for PostingMerge<I, P> {
    type Item = P;

    #[allow(clippy::indexing_slicing, reason = "Each number in the heap came from numbering these streams, and none is ever removed.")]
    fn next(&mut self) -> Option<P> {
        while let Some(Reverse((position, stream))) = self.next.pop() {
            if let Some(next) = self.streams[stream].next() {
                self.next.push(Reverse((next, stream)));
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
    use rtdb_domain::cell::PLACE_CELLS;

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

    #[test]
    fn hash_postings_keep_an_open_owner_snapshot_while_the_writer_changes_the_index() {
        let mut next = HashRangeIndex::default();
        let range = KeyHashRange::new(0, PLACE_CELLS).unwrap();
        next.insert(42, 1);
        let snapshot = next.clone();
        next.remove(42, 1);
        next.insert(42, 2);
        assert_eq!(snapshot.read(range, Bound::Unbounded, 2).collect::<Vec<_>>(), [1]);
        assert_eq!(next.read(range, Bound::Unbounded, 2).collect::<Vec<_>>(), [2]);
    }

    #[test]
    fn hash_postings_seed_one_due_from_the_newest_unconsumed_window() {
        let mut index = HashRangeIndex::default();
        for (hash, receipt) in [(25, 2), (25, 7), (75, 4), (75, 8), (105, 6)] {
            index.insert(hash, receipt);
        }
        let left = KeyHashRange::new(0, 50).unwrap();
        let right = KeyHashRange::new(50, 100).unwrap();
        let windows = [(left, Bound::Excluded(7)), (right, Bound::Excluded(3))];
        assert_eq!(index.newest_in_windows(windows, 7, |_| true), Some(4));
        assert_eq!(index.newest_in_windows(windows, 8, |_| true), Some(8));
        assert_eq!(index.newest_in_windows([(left, Bound::Excluded(7))], 7, |_| true), None);
        assert_eq!(index.newest_in_windows(windows, 2, |_| true), None);
        let whole = [(left, Bound::Unbounded), (right, Bound::Unbounded)];
        for (skipped, newest) in [(&[8][..], Some(7)), (&[8, 7][..], Some(4)), (&[7, 4][..], Some(8)), (&[2, 4, 7, 8][..], None)] {
            assert_eq!(index.newest_in_windows(whole, 8, |receipt| !skipped.contains(&receipt)), newest);
        }
    }
}

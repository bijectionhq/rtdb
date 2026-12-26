//! The ordered page's one merge. The secondary-index row paths take their candidates from here:
//! the general evaluator, the index-only projection and the late materialization.
//!
//! [`selection`] owns the comparator and the step, [`page`] where a page stops and what its continuation keeps, and
//! [`observed`] what the answer of a page depends on.
//! This shell only pulls the next entry of the range the step emitted.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) mod keyset;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod candidate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod observed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod page;
pub(crate) mod position;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod step_parts;
mod steps;

use rtdb_index::errors::CORRUPT_SECTION;
use rtdb_value::error::{Anomaly, Result};

pub use selection::ordered_position;
pub use steps::Steps;
use observed::OrderedRun;
use selection::Head;


/// The entries of one candidate row: every entry at its suffix and place, from every range that holds one.
pub struct Candidate<'a, T> {
    pub suffix: &'a [u8],
    pub place: &'a [u8],
    first: (&'a [u8], T),
    ties: Vec<(&'a [u8], T)>,
}

impl<'a, T> Candidate<'a, T> {
    /// The logical key of its first entry. Every entry of a candidate names the same row.
    pub fn key(&self) -> &'a [u8] { self.first.0 }

    pub fn first_entry(&self) -> &T { &self.first.1 }

    pub fn entries(&self) -> impl Iterator<Item = &T> { std::iter::once(&self.first).chain(&self.ties).map(|(_, entry)| entry) }

    pub fn count(&self) -> usize { candidate::entry_count(self.ties.len()) }

    /// Its logical keys, each once. Slices of one version timeline share a key and arrive together.
    pub fn keys(&self) -> impl Iterator<Item = &'a [u8]> {
        let mut previous = None;
        std::iter::once(&self.first).chain(&self.ties).map(|(key, _)| *key)
            .filter(move |key| candidate::first_of_key(&mut previous, *key))
    }
}

struct Run<'a, I, T> {
    entries: I,
    head: Option<(&'a [u8], T)>,
    suffix_start: usize,
}

/// Merges the ranges of one ordered page. Each range yields `(logical key, entry)` in the page's direction.
/// It holds one entry of each range, so a caller that stops early has read one entry past its last candidate at most
/// in each range.
pub struct OrderedMerge<'a, I, T> {
    reverse: bool,
    heads: Vec<Head<'a>>,
    runs: Vec<Run<'a, I, T>>,
}

impl<'a, I: Iterator<Item = (&'a [u8], T)>, T> OrderedMerge<'a, I, T> {
    pub fn new<'run>(reverse: bool, ranges: impl IntoIterator<Item = (&'run OrderedRun<'a>, I)>) -> Result<Self>
    where 'a: 'run {
        let mut heads = Vec::new();
        let mut runs = Vec::new();
        for (range, (bound, mut entries)) in ranges.into_iter().enumerate() {
            let head = entries.next();
            if let Some(suffix) = offered_suffix(head.as_ref().map(|entry| entry.0), bound.suffix_start)? {
                heads.push(candidate::head_seat(suffix, bound.place, range));
            }
            runs.push(Run { entries, head, suffix_start: bound.suffix_start });
        }
        selection::arrange(reverse, &mut heads);
        Ok(Self { reverse, heads, runs })
    }

    /// Whether a candidate remains, without reading another entry.
    pub fn has_more(&self) -> bool { candidate::position_of(self.heads.first().copied()).is_some() }

    /// Whether a page stops here on its work allowance with candidates left for a continuation.
    pub fn stops_short(&self, examined: usize, work: usize) -> bool { page::stops_short(examined, work, self.heads.len()) }

    /// The next candidate in page order with every entry tied at its position, so no page or work limit splits a tie.
    pub fn next_candidate(&mut self) -> Result<Option<Candidate<'a, T>>> {
        let Some((suffix, place)) = candidate::position_of(self.heads.first().copied()) else { return Ok(None) };
        let first = self.advance()?;
        let mut ties = Vec::new();
        while candidate::tied(self.reverse, suffix, place, candidate::position_of(self.heads.first().copied())) {
            ties.push(self.advance()?);
        }
        Ok(Some(Candidate { suffix, place, first, ties }))
    }

    /// Takes the least head's entry and offers the step the next entry of the same range.
    fn advance(&mut self) -> Result<(&'a [u8], T)> {
        let range = candidate::range_of(self.heads.first().copied()).ok_or_else(disordered)?;
        let run = self.runs.get_mut(range).ok_or_else(disordered)?;
        let next = run.entries.next();
        let suffix = offered_suffix(next.as_ref().map(|entry| entry.0), run.suffix_start)?;
        selection::advance(self.reverse, &mut self.heads, suffix).ok_or_else(disordered)?;
        std::mem::replace(&mut run.head, next).ok_or_else(disordered)
    }
}

/// Slices of one row version timeline follow ascending valid time in either page direction.
/// The sort is stable, and the slices of one row are disjoint.
pub fn order_slices<T>(slices: &mut [T], valid_from: impl FnMut(&T) -> i64) { slices.sort_by_key(valid_from); }

fn offered_suffix(key: Option<&[u8]>, start: usize) -> Result<Option<&[u8]>> {
    candidate::offered(key, start).map_err(|_| disordered())
}

fn disordered() -> Anomaly { Anomaly::from_code(CORRUPT_SECTION, "An ordered index range is not in key order") }

#[cfg(test)]
mod tests {
    use super::*;

    type Entry = (&'static [u8], u8);
    type Range = (OrderedRun<'static>, Vec<Entry>);
    type Emitted = (&'static [u8], &'static [u8], Vec<u8>);

    /// Every test key carries a one-byte prefix that its range fixes.
    fn range(place: &'static [u8], entries: Vec<Entry>) -> Range {
        (OrderedRun { range: (Vec::new(), Vec::new()), suffix_start: 1, place }, entries)
    }

    fn entry(key: &'static [u8], number: u8) -> Entry { (key, number) }

    fn emitted(suffix: &'static [u8], place: &'static [u8], entries: Vec<u8>) -> Emitted { (suffix, place, entries) }

    fn merge(reverse: bool, ranges: &[Range]) -> Result<OrderedMerge<'static, std::vec::IntoIter<Entry>, u8>> {
        OrderedMerge::new(reverse, ranges.iter().map(|(bound, entries)| (bound, entries.clone().into_iter())))
    }

    fn drain(reverse: bool, ranges: &[Range]) -> Result<Vec<Emitted>> {
        let mut merge = merge(reverse, ranges)?;
        let mut out = Vec::new();
        while let Some(candidate) = merge.next_candidate()? {
            out.push(emitted(candidate.suffix, candidate.place, candidate.entries().copied().collect()));
        }
        assert!(!merge.has_more());
        Ok(out)
    }

    #[test]
    fn suffixes_follow_the_direction_and_places_ascend_in_both() {
        let forward = drain(false, &[
            range(b"q", vec![entry(b"xa", 1), entry(b"xc", 2)]), range(b"p", vec![entry(b"ya", 3), entry(b"yb", 4)]),
        ]).unwrap();
        assert_eq!(forward, vec![
            emitted(b"a", b"p", vec![3]), emitted(b"a", b"q", vec![1]), emitted(b"b", b"p", vec![4]), emitted(b"c", b"q", vec![2]),
        ]);
        let reverse = drain(true, &[
            range(b"q", vec![entry(b"xc", 2), entry(b"xa", 1)]), range(b"p", vec![entry(b"yb", 4), entry(b"ya", 3)]),
        ]).unwrap();
        assert_eq!(reverse, vec![
            emitted(b"c", b"q", vec![2]), emitted(b"b", b"p", vec![4]), emitted(b"a", b"p", vec![3]), emitted(b"a", b"q", vec![1]),
        ]);
    }

    #[test]
    fn a_candidate_holds_every_tied_slice_so_a_limit_cannot_split_it() {
        // Two ranges hold slices of one row at one suffix. A caller that stops after one candidate has all four.
        let mut merge = merge(false, &[
            range(b"p", vec![entry(b"xa", 1), entry(b"xa", 2), entry(b"xb", 5)]), range(b"p", vec![entry(b"ya", 3), entry(b"ya", 4)]),
        ]).unwrap();
        let first = merge.next_candidate().unwrap().unwrap();
        assert_eq!(first.entries().copied().collect::<Vec<_>>(), vec![1, 2, 3, 4]);
        assert_eq!(first.count(), 4);
        assert_eq!(first.keys().map(<[u8]>::to_vec).collect::<Vec<_>>(), vec![b"xa".to_vec(), b"ya".to_vec()]);
        assert!(merge.has_more());
    }

    #[test]
    fn the_order_of_the_ranges_changes_no_candidate() {
        let ranges = || [
            range(b"r", vec![entry(b"xb", 1)]),
            range(b"p", vec![entry(b"xb", 2), entry(b"xd", 3)]),
            range(b"q", vec![entry(b"xa", 4), entry(b"xb", 5)]),
        ];
        let expected = drain(false, &ranges()).unwrap();
        for turn in 0..3 {
            let mut turned = ranges();
            turned.rotate_left(turn);
            assert_eq!(drain(false, &turned).unwrap(), expected);
            turned.reverse();
            assert_eq!(drain(false, &turned).unwrap(), expected);
        }
    }

    #[test]
    fn exhausted_ranges_leave_the_seats_of_later_ranges_intact() {
        for reverse in [false, true] {
            let ranges = [range(b"a", vec![]), range(b"b", vec![entry(b"x", 1), entry(b"x", 2)]), range(b"c", vec![])];
            let mut merged = merge(reverse, &ranges).unwrap();
            assert!(merged.has_more());
            let row = merged.next_candidate().unwrap().unwrap();
            assert_eq!((row.suffix, row.place, row.count()), (&b""[..], &b"b"[..], 2));
            assert_eq!(row.entries().copied().collect::<Vec<_>>(), [1, 2]);
            assert!(!merged.has_more());
            assert!(merged.next_candidate().unwrap().is_none());
        }
    }

    #[test]
    fn only_a_complete_prefix_can_leave_an_empty_suffix() {
        for reverse in [false, true] {
            let entries = [range(b"p", vec![entry(b"x", 1), entry(b"x", 2)]), range(b"q", vec![entry(b"y", 3)])];
            assert_eq!(drain(reverse, &entries).unwrap(), vec![emitted(b"", b"p", vec![1, 2]), emitted(b"", b"q", vec![3])]);
            for keys in [vec![entry(b"", 1)], vec![entry(b"x", 1), entry(b"", 2)]] {
                assert_eq!(drain(reverse, &[range(b"p", keys)]).unwrap_err().code, CORRUPT_SECTION);
            }
        }
        assert_eq!(candidate::suffix(b"k", 0), Some(&b"k"[..]));
        assert_eq!(candidate::suffix(b"k", usize::MAX), None);
    }

    #[test]
    fn equal_suffixes_share_one_candidate_but_keep_distinct_logical_keys() {
        for reverse in [false, true] {
            let mut merged = merge(reverse, &[
                range(b"p", vec![entry(b"xa", 1), entry(b"xa", 2)]),
                range(b"p", vec![entry(b"ya", 3)]),
            ]).unwrap();
            let row = merged.next_candidate().unwrap().unwrap();
            assert_eq!(row.keys().collect::<Vec<_>>(), vec![&b"xa"[..], &b"ya"[..]]);
            assert!(!merged.has_more());
        }
    }

    #[test]
    fn a_range_that_goes_backwards_is_corrupt_and_never_misordered() {
        for (reverse, entries) in [
            (false, vec![entry(b"xb", 1), entry(b"xa", 2)]), (true, vec![entry(b"xa", 1), entry(b"xb", 2)]),
        ] {
            assert_eq!(drain(reverse, &[range(b"p", entries)]).unwrap_err().code, CORRUPT_SECTION);
        }
    }

    #[test]
    fn slices_ascend_in_valid_time() {
        let mut slices = [(30, 'c'), (10, 'a'), (20, 'b')];
        order_slices(&mut slices, |slice| slice.0);
        assert_eq!(slices, [(10, 'a'), (20, 'b'), (30, 'c')]);
    }
}

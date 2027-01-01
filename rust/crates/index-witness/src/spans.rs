//! The key ranges of a footprint, in the one form that a lookup by bisection reads.

#[path = "spans_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spans_step;
use spans_step as step;

use rtdb_storage_encoding::index_key::KeyRange;
use serde::{Deserialize, Serialize};

use crate::{cover::{contains, is_separated, merged, paired, sharing}, written::{Measure, Written, meets, totalled}};

/// Open ranges in ascending order with a gap between two of them.
///
/// No writer is known that stored another form. A decode takes a list in it as it is, and brings any other list into it
/// without the loss of a key, so no stored footprint is refused and none is read wrong.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "Vec<KeyRange>")]
pub(crate) struct Spans(Vec<KeyRange>);

impl From<Vec<KeyRange>> for Spans {
    fn from(mut ranges: Vec<KeyRange>) -> Self {
        if is_separated(&ranges) { return Self(ranges); }
        if step::needs_sort(ranges.len()) {
            ranges.sort_unstable_by(|left, right| right.cmp(left));
        }
        Self(merged(ranges))
    }
}

impl Spans {
    pub(crate) fn iter(&self) -> std::slice::Iter<'_, KeyRange> { self.0.iter() }

    pub(crate) fn len(&self) -> usize { self.0.len() }

    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        step::has_ranges(self.len()) && contains(&self.0, key)
    }

    /// Whether a commit wrote one of these keys.
    pub(crate) fn met_by(&self, written: &[Written<'_>]) -> bool {
        step::has_work(self.len(), written.len()) && meets(&self.0, written)
    }

    /// The sum `total` over these keys after a commit, or none where it does not fit.
    pub(crate) fn totalled(&self, total: i128, written: &[Written<'_>], by: Measure) -> Option<i128> {
        if !step::has_work(self.len(), written.len()) { return Some(total); }
        totalled(total, &self.0, written, by)
    }

    /// The ranges that can share a key with `range`.
    pub(crate) fn sharing<'a>(&'a self, range: &KeyRange) -> impl Iterator<Item = &'a KeyRange> + use<'a> {
        let (start, end) = sharing(&self.0, range);
        let (skip, take) = step::skip_take(start, end, self.len());
        self.0.iter().skip(skip).take(take)
    }

    /// Each second range joined with the one before it where `joins` allows it.
    pub(crate) fn pair_neighbours(&mut self, joins: impl Fn(&KeyRange, &KeyRange) -> bool) {
        if !step::has_pair(self.len()) { return; }
        let mut descending = std::mem::take(&mut self.0);
        descending.reverse();
        self.0 = paired(descending, joins);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::witness::witness_encoding;
    use bincode::Options;

    fn read(ranges: &[KeyRange]) -> Spans {
        witness_encoding().deserialize(&witness_encoding().serialize(ranges).unwrap()).unwrap()
    }

    #[test]
    fn sharing_an_inverted_window_yields_no_ranges() {
        let spans = Spans::from(vec![(vec![1], vec![3]), (vec![5], vec![7])]);
        assert_eq!(spans.sharing(&(vec![7], vec![1])).count(), 0);
        assert_eq!(spans.sharing(&(vec![3], vec![6])).collect::<Vec<_>>(), vec![&spans.0[1]]);
    }

    #[test]
    fn a_stored_list_is_read_as_it_was_written() {
        let range = |lo: &str, hi: &str| (lo.as_bytes().to_vec(), hi.as_bytes().to_vec());
        for ranges in [vec![], vec![range("", "")], vec![range("a", "b"), range("c", "d"), range("e", "")]] {
            let spans = Spans::from(ranges.clone());
            assert_eq!(spans.0, ranges);
            assert_eq!(witness_encoding().serialize(&spans).unwrap(), witness_encoding().serialize(&ranges).unwrap());
            assert_eq!(read(&ranges), spans);
        }
        for ranges in [
            vec![range("c", "d"), range("a", "b")], vec![range("a", ""), range("b", "c")], vec![range("a", "c"), range("b", "d")],
            vec![range("a", "b"), range("b", "c")], vec![range("d", "d"), range("a", "b")],
        ] {
            let spans = read(&ranges);
            assert!(is_separated(&spans.0));
            for key in ["", "a", "b", "bb", "c", "d", "e"].map(str::as_bytes) {
                let held = ranges.iter().any(|range| rtdb_storage_encoding::index_key::KeySpan::of(range).holds(key));
                assert_eq!(spans.contains(key), held, "{key:?} in {ranges:?}");
            }
        }
    }
}

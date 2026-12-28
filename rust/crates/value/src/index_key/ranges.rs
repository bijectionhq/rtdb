//! The keys that several ranges hold together.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[path = "ranges_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ranges_step;
use ranges_step as step;

use super::{KeyRange, KeySpan};

/// Ranges in ascending order, each open, with a gap between any two. A read that asks for them holds no key in a gap.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub struct KeyRanges(Vec<KeyRange>);

impl KeyRanges {
    /// The keys that at least one of `ranges` holds.
    pub fn of<'r>(ranges: impl IntoIterator<Item = &'r KeyRange>) -> Self {
        let mut open: Vec<&KeyRange> = ranges.into_iter().filter(|range| KeySpan::of(range).is_open()).collect();
        open.sort_unstable();
        let mut union: Vec<KeyRange> = Vec::new();
        for (lo, hi) in open {
            match union.last_mut() {
                Some(last) if step::touches(&last.1, lo) => {
                    if step::ends_later(&last.1, hi) { last.1.clone_from(hi); }
                }
                _ => union.push((lo.clone(), hi.clone())),
            }
        }
        Self(union)
    }

    pub fn iter(&self) -> std::slice::Iter<'_, KeyRange> { self.0.iter() }
}

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
impl KeyRanges {
    pub closed spec fn ranges(self) -> Seq<KeyRange> { self.0@ }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeyRanges {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.ranges().len() == 0)))]
    pub fn is_empty(&self) -> bool { step::holds_none(self.0.as_slice()) }

    /// The one range, where there is no other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self.ranges().len() == 1,
        out matches Some(range) ==> *range == self.ranges()[0],
    ))]
    pub fn only(&self) -> Option<&KeyRange> { step::sole(self.0.as_slice()) }
}

impl From<&KeyRange> for KeyRanges {
    fn from(range: &KeyRange) -> Self { Self::of([range]) }
}

impl<'r> IntoIterator for &'r KeyRanges {
    type Item = &'r KeyRange;
    type IntoIter = std::slice::Iter<'r, KeyRange>;
    fn into_iter(self) -> Self::IntoIter { self.iter() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_union_holds_what_one_of_its_ranges_holds_and_leaves_a_gap_between_any_two() {
        let ends = [&b""[..], b"a", b"b", b"b\0", b"c", b"d"];
        let ranges: Vec<KeyRange> = ends.iter().flat_map(|lo| ends.iter().map(move |hi| (lo.to_vec(), hi.to_vec()))).collect();
        let keys = [&b""[..], b"a", b"aa", b"b", b"b\0", b"bb", b"c", b"cc", b"d", b"dd"];
        for left in &ranges {
            for middle in &ranges {
                for right in &ranges {
                    let asked = [left, middle, right];
                    let union = KeyRanges::of(asked);
                    for key in keys {
                        assert_eq!(union.iter().filter(|range| KeySpan::of(range).holds(key)).count(),
                            usize::from(asked.iter().any(|range| KeySpan::of(range).holds(key))), "{key:?} in {asked:?}");
                    }
                    let held: Vec<_> = union.iter().collect();
                    assert!(held.windows(2).all(|pair| !pair[0].1.is_empty() && pair[0].1 < pair[1].0), "{asked:?}");
                }
            }
        }
    }

    #[test]
    fn only_a_single_range_is_the_only_one() {
        let (first, second) = ((b"a".to_vec(), b"b".to_vec()), (b"c".to_vec(), Vec::new()));
        assert_eq!(KeyRanges::from(&first).only(), Some(&first));
        assert_eq!(KeyRanges::of([&second, &first]).only(), None);
        assert!(KeyRanges::from(&(b"b".to_vec(), b"b".to_vec())).is_empty() && KeyRanges::default().only().is_none());
    }
}

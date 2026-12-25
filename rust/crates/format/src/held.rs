//! What a summary proves about the values it covers, and the one rule for skipping them.

use std::ops::Bound;

/// The values of one kind that a page's summary covers, as far as the summary knows them.
///
/// A reader may skip the page only if no covered value can satisfy its predicate under the engine's own comparison.
/// `Unbounded` therefore excludes nothing: a missing bound is not evidence that the values are missing.
#[derive(Clone, Copy, Debug, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Held<B> {
    /// The summary records that no value of the kind exists.
    Absent,
    /// Values of the kind may exist and nothing bounds them.
    Unbounded,
    /// Every value of the kind lies between the two, both included.
    Within(B, B),
}

impl<B: PartialOrd> Held<B> {
    /// Whether a covered value may lie between `least` and `greatest`.
    ///
    /// Only a proven separation excludes. A pair without an order, such as any pair holding a NaN, separates nothing.
    pub fn may_meet(self, least: Bound<B>, greatest: Bound<B>) -> bool {
        let (low, high) = match self {
            Self::Absent => return false,
            Self::Unbounded => return true,
            Self::Within(low, high) => (low, high),
        };
        let below = match least {
            Bound::Unbounded => false,
            Bound::Included(least) => high < least,
            Bound::Excluded(least) => high <= least,
        };
        let above = match greatest {
            Bound::Unbounded => false,
            Bound::Included(greatest) => low > greatest,
            Bound::Excluded(greatest) => low >= greatest,
        };
        !(below || above)
    }
}

#[cfg(test)]
mod tests {
    use super::Held;
    use std::ops::Bound::{self, Excluded, Included, Unbounded};

    #[test]
    fn only_a_range_that_holds_no_covered_value_is_excluded() {
        let endpoints = || (-1..=4).flat_map(|value| [Included(value), Excluded(value)]).chain([Unbounded]);
        let admits = |value: i32, least: Bound<i32>, greatest: Bound<i32>| {
            (match least { Included(least) => value >= least, Excluded(least) => value > least, Unbounded => true })
                && match greatest { Included(greatest) => value <= greatest, Excluded(greatest) => value < greatest, Unbounded => true }
        };
        for low in 0..=3 {
            for high in low..=3 {
                for least in endpoints() {
                    for greatest in endpoints() {
                        let may_meet = Held::Within(low, high).may_meet(least, greatest);
                        if (low..=high).any(|value| admits(value, least, greatest)) {
                            assert!(may_meet, "[{low}, {high}] {least:?} {greatest:?}");
                        }
                        assert!(Held::Unbounded.may_meet(least, greatest));
                        assert!(!Held::Absent.may_meet(least, greatest));
                    }
                }
                assert!(!Held::Within(low, high).may_meet(Excluded(high), Unbounded));
                assert!(!Held::Within(low, high).may_meet(Unbounded, Excluded(low)));
            }
        }
    }

    #[test]
    fn an_unordered_bound_excludes_nothing() {
        for least in [Included(1.0), Excluded(1.0), Included(f64::NAN)] {
            assert!(Held::Within(f64::NAN, f64::NAN).may_meet(least, Unbounded));
            assert!(Held::Within(f64::NAN, f64::NAN).may_meet(Unbounded, least));
        }
        assert!(Held::Within(0.0, 1.0).may_meet(Included(f64::NAN), Included(f64::NAN)));
        assert!(Held::Within(f64::INFINITY, f64::INFINITY).may_meet(Included(f64::INFINITY), Included(f64::INFINITY)));
        assert!(Held::Within(-0.0, -0.0).may_meet(Included(0.0), Included(0.0)));
    }
}

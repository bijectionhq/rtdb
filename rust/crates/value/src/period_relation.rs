//! The relations of SQL:2011 periods: half-open `[lower, upper)` spans of microseconds.
//!
//! A period holds an instant when `lower <= t < upper` (`holds`, Lean `RTDB.Core.Span.mem`). `CONTAINS` of two
//! periods is `covers` (Lean `RTDB.Query.Periods.covers`, which `covers_iff` proves is containment of instants for a
//! nonempty inner period), and `OVERLAPS` and the intersection narrow the periods to the latest lower and earliest
//! upper bound (`narrow`, Lean `Span.inter`) and ask whether that is nonempty (`nonempty`, Lean `Span.nonempty`,
//! whose `nonempty_sound` makes it share an instant). Verus area `period_relation` proves the functions against the
//! specs, and link area `period_relation` proves the specs equal to the Lean definitions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The period `[lower, upper)` holds the instant `point`. Lean `RTDB.Core.Span.mem`.
// lean-link: period_relation = RTDB.Core.Span.mem
pub open spec fn holds(lower: int, upper: int, point: int) -> bool {
    lower <= point && point < upper
}

/// The period `[outer_lower, outer_upper)` covers `[inner_lower, inner_upper)`. Lean `RTDB.Query.Periods.covers`.
// lean-link: period_relation = RTDB.Query.Periods.covers
pub open spec fn covers(outer_lower: int, outer_upper: int, inner_lower: int, inner_upper: int) -> bool {
    outer_lower <= inner_lower && inner_upper <= outer_upper
}

/// The period `[lower, upper)` holds an instant. Lean `RTDB.Core.Span.nonempty`.
// lean-link: period_relation = RTDB.Core.Span.nonempty
pub open spec fn spans(lower: int, upper: int) -> bool {
    lower < upper
}

}

/// `PERIOD CONTAINS` of an instant: the period holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == holds(lower as int, upper as int, point as int),
))]
pub fn contains_point(lower: i64, upper: i64, point: i128) -> bool {
    lower as i128 <= point && point < upper as i128
}

/// `PERIOD CONTAINS` of a period: the first covers the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(outer_lower as int, outer_upper as int, inner_lower as int, inner_upper as int),
))]
pub fn contains(outer_lower: i64, outer_upper: i64, inner_lower: i64, inner_upper: i64) -> bool {
    outer_lower <= inner_lower && inner_upper <= outer_upper
}

/// The bounds of `[lower, upper)` narrowed by `[from, to)`: the later lower and the earlier upper bound, as
/// `Span.inter` reads them before it clamps an empty result.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == if lower >= from { lower } else { from },
        out.1 == if upper <= to { upper } else { to },
))]
pub fn narrow(lower: i64, upper: i64, from: i64, to: i64) -> (i64, i64) {
    (if lower >= from { lower } else { from }, if upper <= to { upper } else { to })
}

/// Whether the period `[lower, upper)` holds an instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == spans(lower as int, upper as int),
))]
pub fn nonempty(lower: i64, upper: i64) -> bool {
    lower < upper
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn periods_are_half_open() {
        assert!(contains_point(1, 5, 1));
        assert!(!contains_point(1, 5, 5));
        assert!(contains(0, 10, 2, 10));
        assert!(!contains(0, 10, 2, 11));
        assert_eq!(narrow(0, 10, 5, 20), (5, 10));
        assert!(nonempty(5, 10));
        assert!(!nonempty(10, 10));
    }
}

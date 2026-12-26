//! Point-selection budgets and the time coverage of row claims.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum keys or places materialized by one table selection.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SELECTION_LIMIT: usize = 4096;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (existing as int) + incoming <= 4096,
))]
pub(crate) fn selection_fits(existing: usize, incoming: usize) -> bool {
    existing.saturating_add(incoming) <= SELECTION_LIMIT
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (ids as int) * places <= 4096,
))]
pub(crate) fn expansion_fits(ids: usize, places: usize) -> bool {
    ids.saturating_mul(places) <= SELECTION_LIMIT
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> 1 <= rows <= 4096,
))]
pub(crate) fn disjunction_fits(rows: usize) -> bool {
    rows != 0 && selection_fits(0, rows)
}

/// A large row set can retain its place restriction even after it loses point precision.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Coverage<T> { Unbounded, Places, Rows(T) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unbounded <==> places > 4096,
    out is Places <==> (places <= 4096 && (ids is None || (ids->0).0 > 4096)),
    out is Rows <==> (places <= 4096 && ids is Some && (ids->0).0 <= 4096),
    out is Rows ==> out == Coverage::Rows((ids->0).1),
))]
pub(crate) fn coverage<T>(places: usize, ids: Option<(usize, T)>) -> Coverage<T> {
    if !selection_fits(0, places) { return Coverage::Unbounded; }
    match ids {
        Some((count, keys)) => if selection_fits(0, count) { Coverage::Rows(keys) } else { Coverage::Places },
        None => Coverage::Places,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!default_time || includes_expired),
))]
pub(crate) fn reads_ended(default_time: bool, includes_expired: bool) -> bool {
    !default_time || includes_expired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (at_cut && !reads_ended_versions),
))]
pub(crate) fn standing_claim(at_cut: bool, reads_ended_versions: bool) -> bool {
    at_cut && !reads_ended_versions
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_expansions_keep_their_places_only_within_the_place_budget() {
        assert_eq!(coverage(4096, Some((4096, 42))), Coverage::Rows(42));
        assert_eq!(coverage(4096, Some((4097, 42))), Coverage::Places);
        assert_eq!(coverage(4097, Some((0, 42))), Coverage::Unbounded);
        assert!(expansion_fits(usize::MAX, 0));
        assert!(!expansion_fits(usize::MAX, 2));
        assert!(!selection_fits(usize::MAX, 1));
        assert!(!disjunction_fits(0));
        assert!(disjunction_fits(4096));
    }
}

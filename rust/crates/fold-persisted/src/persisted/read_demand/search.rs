//! Search a monotone sequence of projected batch numbers for its last position at or below a request.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Compare the complete database identifiers before projecting any position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (requested == current)))]
pub(super) fn same_scope(requested: u128, current: u128) -> bool {
    requested == current
}

/// The current projected position itself is eligible.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (latest < requested)))]
pub(super) fn ahead(requested: u64, latest: u64) -> bool {
    requested > latest
}

/// Only the head can stand without a surviving data time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match retained {
        Some(time) => Some(time),
        None => if position == head { Some(minimum) } else { None },
    },
))]
pub(super) fn clock<T>(position: u64, head: u64, retained: Option<T>, minimum: T) -> Option<T> {
    match retained {
        Some(time) => Some(time),
        None if position == head => Some(minimum),
        None => None,
    }
}

/// Round up so that a match advances even with one position left to inspect.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> low < high,
    out matches Some(middle) ==> low < middle <= high && middle == high - (high - low) / 2,
))]
pub(super) fn probe(low: u64, high: u64) -> Option<u64> {
    if low < high { Some(high - (high - low) / 2) } else { None }
}

/// Equal projected numbers can span many invisible batches.
/// Keep looking to the right on an exact match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low < middle <= high,
    ensures
        low <= out.0 <= out.1 <= high,
        out.1 - out.0 < high - low,
        seen <= requested ==> out == (middle, high),
        seen > requested ==> out.0 == low && out.1 + 1 == middle,
))]
pub(super) fn narrow(low: u64, high: u64, middle: u64, seen: u64, requested: u64) -> (u64, u64) {
    if seen <= requested { (middle, high) } else { (low, middle - 1) }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Resolution {
    Gap,
    Here,
    Cap(u64),
}

/// A cap can move an exact match back to a surviving position, never fill a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Gap <==> seen != requested,
    out is Here <==> seen == requested && cap is None,
    out is Cap <==> seen == requested && cap is Some,
    out matches Resolution::Cap(position) ==> cap == Some(position),
))]
pub(super) fn resolve(seen: u64, requested: u64, cap: Option<u64>) -> Resolution {
    if seen != requested { return Resolution::Gap; }
    match cap { Some(position) => Resolution::Cap(position), None => Resolution::Here }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_upper_probe_keeps_the_last_match_without_wrapping() {
        assert!(same_scope(0, 0));
        assert!(!same_scope(0, 1 << 127));
        assert!(!ahead(u64::MAX, u64::MAX));
        assert!(ahead(u64::MAX, u64::MAX - 1));
        assert_eq!(probe(0, u64::MAX), Some(1_u64 << 63));
        assert_eq!(probe(u64::MAX - 1, u64::MAX), Some(u64::MAX));
        assert_eq!(probe(u64::MAX, u64::MAX), None);
        assert_eq!(narrow(1, 5, 3, 7, 7), (3, 5));
        assert_eq!(narrow(1, 5, 3, 8, 7), (1, 2));
    }

    #[test]
    fn a_restore_cap_never_fills_a_gap_or_supplies_a_missing_clock() {
        assert_eq!(resolve(4, 5, Some(2)), Resolution::Gap);
        assert_eq!(resolve(4, 4, Some(0)), Resolution::Cap(0));
        assert_eq!(resolve(4, 4, None), Resolution::Here);
        assert_eq!(clock(3, 4, None, -1), None);
        assert_eq!(clock(4, 4, None, -1), Some(-1));
        assert_eq!(clock(4, 4, Some(2), -1), Some(2));
    }
}

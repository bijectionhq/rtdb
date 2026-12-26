//! How the record of a held read moves: the judgement that it rests on, and the time of the next one.
//!
//! A record is `(last, next)`. The caller compares its own instants and hands the order in, so nothing here reads a clock.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The earlier of two instants, whose order is `order`.
pub(super) open spec fn sooner<T>(one: T, other: T, order: Ordering) -> T {
    if order == Ordering::Greater { other } else { one }
}

/// The record behind a judgement that served the read, by the order of its begin to that of the last one.
pub(super) open spec fn moved<S, T>(held: (S, T), judged: (S, T), order: Ordering) -> (S, T) {
    if order == Ordering::Less { held } else { judged }
}

}

/// Whether a judgement that stands so to the last one takes its place. An earlier one says nothing of later erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> order != Ordering::Less))]
pub(super) fn takes_over(order: Ordering) -> bool {
    match order {
        Ordering::Less => false,
        Ordering::Equal | Ordering::Greater => true,
    }
}

/// Whether the first of two instants lies past the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> order == Ordering::Greater))]
pub(super) fn is_past(order: Ordering) -> bool {
    match order {
        Ordering::Greater => true,
        Ordering::Less | Ordering::Equal => false,
    }
}

/// The earlier of two instants, whose order is `order`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sooner(one, other, order)))]
pub(super) fn earlier<T>(one: T, other: T, order: Ordering) -> T {
    if is_past(order) { other } else { one }
}

/// The record behind a judgement that served the read. `order` is that of its begin to the begin of the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == moved(held, judged, order)))]
pub(super) fn served<S, T>(held: (S, T), judged: (S, T), order: Ordering) -> (S, T) {
    if takes_over(order) { judged } else { held }
}

/// The record behind a check that failed. The read still rests on its last judgement, and is asked for again at `retry`, or
/// at `end` where the window of that judgement ends before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == held.0, out.1 == sooner(end, retry, order),
))]
pub(super) fn postponed<S, T>(held: (S, T), end: T, retry: T, order: Ordering) -> (S, T) {
    let (last, _) = held;
    (last, earlier(end, retry, order))
}

/// Whether a failure says that an erase took rows of the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !since_basis && !retired))]
pub(super) fn is_erased(since_basis: bool, retired: bool) -> bool {
    since_basis || retired
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_earlier_judgement_changes_nothing_and_a_failed_check_keeps_the_last_one() {
        assert_eq!(served((5, 15), (4, 14), Ordering::Less), (5, 15));
        assert_eq!(served((5, 15), (5, 16), Ordering::Equal), (5, 16));
        assert_eq!(served((5, 15), (6, 16), Ordering::Greater), (6, 16));
        assert_eq!(postponed((5, 15), 35, 25, 35.cmp(&25)), (5, 25));
        assert_eq!(postponed((5, 15), 35, 40, 35.cmp(&40)), (5, 35));
        assert!(is_erased(true, false) && is_erased(false, true) && !is_erased(false, false));
    }
}

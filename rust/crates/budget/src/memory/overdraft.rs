//! What a budget can hold beyond its parent, what it gives back, and when its turn ends.
//!
//! `verification/verus/byte_budget` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Concurrent claims can have passed the same limit check before either was counted.
/// Only the locked balance includes every outstanding charge against the reserve.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total == beyond + bytes,
        out is None <==> beyond + bytes > usize::MAX,
))]
pub(super) fn charge(beyond: usize, bytes: usize) -> Option<usize> {
    beyond.checked_add(bytes)
}

/// Of `bytes` released by an overdraft that holds `beyond` bytes its parent had no room for, those that end the excess. The
/// parent gets back the others. The excess ends first, so the parent never gets back more than it gave.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= bytes, out <= beyond,
        out < bytes ==> out == beyond,
))]
pub(super) fn repaid(beyond: usize, bytes: usize) -> usize {
    if bytes < beyond { bytes } else { beyond }
}

/// Whether an overdraft that holds `beyond` bytes more than its parent had room for keeps its turn. One that waited for the turn
/// `waited` keeps it to its end. Any other gives it back as soon as it holds no excess, or no other overdraft would ever get it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out ==> beyond == 0,
        beyond == 0 && !waited ==> !out,
        waited ==> out,
))]
pub(super) fn keeps_turn(beyond: usize, waited: bool) -> bool { beyond != 0 || waited }

/// Returns the excess repaid, the remaining balance and whether to retain the turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <= bytes,
        out.0 + out.1 == beyond,
        bytes < beyond ==> out.0 == bytes,
        bytes >= beyond ==> out.0 == beyond,
        out.2 == (waited || bytes < beyond),
))]
pub(super) fn release(beyond: usize, bytes: usize, waited: bool) -> (usize, usize, bool) {
    let paid = repaid(beyond, bytes);
    let left = beyond - paid;
    (paid, left, keeps_turn(left, waited))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn repayment_ends_an_ordinary_turn_only_at_zero() {
    assert_eq!(release(usize::MAX, usize::MAX - 1, false), (usize::MAX - 1, 1, true));
    assert_eq!(release(5, 5, false), (5, 0, false));
    assert_eq!(release(5, usize::MAX, false), (5, 0, false));
    assert_eq!(release(5, usize::MAX, true), (5, 0, true));
}

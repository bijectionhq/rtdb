//! What an allocation scope owes its credit for the bytes that were charged to it directly.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a scope owes once `bytes` more are charged to it. `None` past the memory that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(sum) => sum as int == owed as int + bytes as int,
        None => owed as int + bytes as int > usize::MAX as int,
    },
))]
pub(super) fn owed_with(owed: usize, bytes: usize) -> Option<usize> {
    if bytes <= usize::MAX - owed { Some(owed + bytes) } else { None }
}

/// What a scope hands over, and what it owes after that. It hands over everything, so nothing is given back twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == owed, out.1 == 0,
))]
pub(super) fn handed_over(owed: usize) -> (usize, usize) {
    (owed, 0)
}

/// Whether a scope that ends still has bytes to give back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> owed == 0,
))]
pub(super) fn owes_release(owed: usize) -> bool {
    owed != 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_scope_hands_over_what_it_owes_once() {
        assert_eq!(owed_with(3, usize::MAX - 3), Some(usize::MAX));
        assert_eq!(owed_with(4, usize::MAX - 3), None);
        let (taken, left) = handed_over(7);
        assert_eq!((taken, owes_release(left)), (7, false));
        assert_eq!(handed_over(left), (0, 0));
        assert!(owes_release(1));
    }
}

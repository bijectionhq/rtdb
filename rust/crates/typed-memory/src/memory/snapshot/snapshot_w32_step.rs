//! How the size of a full snapshot is counted against its limit, and when the size of an entry is known already.
//!
//! `verification/verus/w32_c01_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What is left of an allowance. One that was exceeded stays so.
pub(super) open spec fn left_after(left: Option<usize>, length: usize) -> Option<usize> {
    match left {
        Some(bytes) => if length <= bytes { Some((bytes - length) as usize) } else { None },
        None => None,
    }
}

pub(super) open spec fn taken(before: usize, after: Option<usize>) -> Option<usize> {
    match after {
        Some(rest) => if rest <= before { Some((before - rest) as usize) } else { None },
        None => None,
    }
}

pub(super) open spec fn known(held: Option<(bool, usize)>) -> Option<usize> {
    match held {
        Some((same, length)) => if same { Some(length) } else { None },
        None => None,
    }
}

}

/// Charges `length` bytes. An allowance that they exceed is gone, and no later and smaller charge brings it back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == left_after(left, length)))]
pub(super) fn charged(left: Option<usize>, length: usize) -> Option<usize> {
    match left {
        Some(bytes) => {
            if length <= bytes { Some(bytes - length) } else { None }
        }
        None => None,
    }
}

/// The bytes that were charged between two readings of one allowance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == taken(before, after)))]
pub(super) fn spent(before: usize, after: Option<usize>) -> Option<usize> {
    match after {
        Some(rest) => {
            if rest <= before { Some(before - rest) } else { None }
        }
        None => None,
    }
}

/// The size of an entry that was counted before. `held` says whether that was this very entry, and what it took.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == known(held)))]
pub(super) fn known_size(held: Option<(bool, usize)>) -> Option<usize> {
    match held {
        Some((same, length)) => {
            if same { Some(length) } else { None }
        }
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_exceeded_allowance_never_comes_back() {
        assert_eq!(charged(Some(5), 5), Some(0));
        assert_eq!(charged(Some(5), 6), None);
        assert_eq!(charged(None, 0), None);
    }

    #[test]
    fn the_size_of_another_entry_is_not_taken() {
        assert_eq!(known_size(Some((true, 9))), Some(9));
        assert_eq!(known_size(Some((false, 9))), None);
        assert_eq!(spent(9, Some(4)), Some(5));
        assert_eq!(spent(9, None), None);
    }
}

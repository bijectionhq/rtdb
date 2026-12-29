//! How long a node waits before it tests its segment keys for a seat again, and before it asks a successor again.
//!
//! Every wait is a first one, twice as long for each time, up to a most. Times are microseconds. The Verus area `key_waits`
//! proves the waits.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Two to the power of `times`.
#[verifier::opaque]
pub(super) open spec fn twice(times: nat) -> nat
    decreases times,
{
    if times == 0 { 1 } else { 2 * twice((times - 1) as nat) }
}

pub(super) open spec fn at_most(wait: int, most: u64) -> int { if wait < most { wait } else { most as int } }

/// The wait before the next test after `alike` tests with one outcome.
pub(super) open spec fn wait_to_test_of(alike: u32, first: u64, most: u64) -> int {
    at_most(first * twice(if alike == 0 { 0 } else { (alike - 1) as nat }), most)
}

pub(super) proof fn twice_is_positive(times: nat)
    ensures twice(times) >= 1,
    decreases times,
{
    reveal(twice);
    if times > 0 { twice_is_positive((times - 1) as nat); }
}

} // verus!

/// `first`, twice as long for each of `times`, and never longer than `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_most(first * twice(times as nat), most)))]
pub(super) fn doubled(first: u64, times: u32, most: u64) -> u64 {
    let mut wait = first;
    let mut left = times;
    #[cfg(verus_keep_ghost)]
    proof! {
        twice_is_positive(times as nat);
        assert(first * twice(times as nat) >= first) by (nonlinear_arith) requires twice(times as nat) >= 1, first >= 0;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= times,
            wait < most ==> wait * twice(left as nat) == first * twice(times as nat),
            wait >= most ==> first * twice(times as nat) >= most,
        decreases left,
    ))]
    while left > 0 && wait < most {
        #[cfg(verus_keep_ghost)]
        proof! {
            let half = twice((left - 1) as nat);
            twice_is_positive((left - 1) as nat);
            assert(twice(left as nat) == 2 * half) by { reveal(twice); }
            assert(wait * (2 * half) == (wait + wait) * half) by (nonlinear_arith);
            assert((wait + wait) * half >= wait + wait) by (nonlinear_arith) requires half >= 1, wait >= 0;
        }
        wait = if wait > most - wait { most } else { wait + wait };
        left -= 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if wait < most {
            assert(twice(0) == 1) by { reveal(twice); }
            assert(wait * 1 == wait) by (nonlinear_arith);
        }
    }
    if wait < most { wait } else { most }
}

/// The wait before the next own test of a seat after `alike` tests in a row with the same outcome.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == wait_to_test_of(alike, first, most)))]
pub(super) fn wait_to_test(alike: u32, first: u64, most: u64) -> u64 {
    doubled(first, if alike == 0 { 0 } else { alike - 1 }, most)
}

/// Whether another own test is due. `last` gives how many tests of this seat in a row had one outcome, and how long ago the last
/// one began. A seat that was never tested is due at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> last is None || last->Some_0.1 >= wait_to_test_of(last->Some_0.0, first, most),
))]
pub(super) fn test_due(last: Option<(u32, u64)>, first: u64, most: u64) -> bool {
    match last {
        Some((alike, since)) => since >= wait_to_test(alike, first, most),
        None => true,
    }
}

/// Continue the streak only for another identical outcome on the same writer and segment.
/// The previous observation carries seat equality, outcome and count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        last is None ==> out == 1,
        last is Some ==> {
            let (same, prior, count) = last->Some_0;
            out == if !same || prior != worked { 1 }
                   else if count == u32::MAX { count as int }
                   else { count + 1 }
        },
))]
pub(super) fn streak(last: Option<(bool, bool, u32)>, worked: bool) -> u32 {
    match last {
        Some((true, prior, count)) if prior == worked => {
            if count == u32::MAX { count } else { count + 1 }
        }
        _ => 1,
    }
}

/// A test of a different seat never delays this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> last is None || !last->Some_0.0
        || last->Some_0.2 >= wait_to_test_of(last->Some_0.1, first, most),
))]
pub(super) fn seat_due(last: Option<(bool, u32, u64)>, first: u64, most: u64) -> bool {
    let own = match last {
        Some((true, alike, since)) => Some((alike, since)),
        Some((false, _, _)) | None => None,
    };
    test_due(own, first, most)
}

/// Cap a duration in microseconds at the largest delay the scheduler can represent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= micros, out == micros || out == u64::MAX,
))]
pub(super) fn capped_micros(micros: u128) -> u64 {
    if micros > u64::MAX as u128 { u64::MAX } else { micros as u64 }
}

/// Each move doubles the wait, with a saturating exponent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == at_most(first * twice(if moves > u32::MAX { u32::MAX as nat } else { moves as nat }), u64::MAX),
))]
pub(super) fn move_wait(first: u64, moves: usize) -> u64 {
    let times = if (moves as u128) > u32::MAX as u128 { u32::MAX } else { moves as u32 };
    doubled(first, times, u64::MAX)
}

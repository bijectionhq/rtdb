//! Which held window a sought range is looked for in.
//!
//! `verification/verus/w22_c02_steps` mounts this file and `rust/crates/typed-engine` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `out` passes the test and the window behind it does not. None says that the first window already fails.
pub open spec fn is_last<F: Fn(usize) -> bool>(starts: F, count: usize, out: Option<usize>) -> bool {
    match out {
        Some(last) => last < count && call_ensures(starts, (last,), true)
            && (last + 1 < count ==> call_ensures(starts, ((last + 1) as usize,), false)),
        None => count == 0 || call_ensures(starts, (0usize,), false),
    }
}
}

/// The last of `count` windows, which come by their starts, that starts at or before what is sought. `starts` says whether
/// one does. The windows are disjoint, so no other one can hold the sought range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: usize| at < count ==> #[trigger] call_requires(starts, (at,)),
    ensures is_last(starts, count, out),
))]
pub(super) fn last_start<F: Fn(usize) -> bool>(count: usize, starts: F) -> Option<usize> {
    let mut low = 0usize;
    let mut high = count;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= count,
            forall|at: usize| at < count ==> #[trigger] call_requires(starts, (at,)),
            low > 0 ==> call_ensures(starts, ((low - 1) as usize,), true),
            high < count ==> call_ensures(starts, (high,), false),
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        if starts(middle) { low = middle + 1; } else { high = middle; }
    }
    if low == 0 { None } else { Some(low - 1) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_last_window_that_starts_in_time_is_found_for_every_split() {
        for count in 0..9_usize {
            for passing in 0..=count {
                assert_eq!(last_start(count, |at| at < passing), passing.checked_sub(1), "{passing} of {count}");
            }
        }
    }
}

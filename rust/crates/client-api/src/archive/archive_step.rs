//! Where a page of a sweep stands in its copy, and what a source gave that says that it delivered.
//!
//! `verification/verus/w39_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The ordinal of the page after a cursor. A sweep without one starts at the first page.
pub(super) open spec fn ordinal_after(at: Option<u64>) -> u64 {
    match at { Some(ordinal) => ordinal, None => 0 }
}

}

/// The ordinal of the next page, where `at` is the one that the cursor of the sweep names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ordinal_after(at)))]
pub(super) fn page_ordinal(at: Option<u64>) -> u64 {
    match at {
        Some(ordinal) => ordinal,
        None => 0,
    }
}

/// Whether a page is the last one of its copy. `follows` says that a unit comes after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !follows))]
pub(super) fn is_last(follows: bool) -> bool {
    !follows
}

/// What the source gave. One that says that it delivered and did not is a source without an answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    taken is None ==> out == Err::<T, E>(silent),
    taken matches Some(answer) ==> out == answer,
))]
pub(super) fn delivered<T, E>(taken: Option<Result<T, E>>, silent: E) -> Result<T, E> {
    match taken {
        Some(answer) => answer,
        None => Err(silent),
    }
}

//! A page request's limit: a zero request asks for the most a page may hold, any other request is cut to it.
//!
//! Answer rows, ranked hits and change groups and bytes all read their page size through this one rule. Lean
//! `RTDB.Read.Changes.requestLimit` states it with its laws: the page is a prefix of what remains, holds at most
//! `most` items and never more than a nonzero request, and is never empty while `most` is positive and items remain,
//! so a paging reader always advances. `verification/verus/request_limit` mounts this file.
//!
//! A protocol request that names its page size is admitted by the refusing form of the rule, `admitted_limit`
//! (Lean `RTDB.Read.Changes.admittedLimit`): a zero request asks for the page's default, a request past the page's
//! bound is refused rather than cut, and any other request is answered exactly.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// Lean `RTDB.Read.Changes.requestLimit`, case for case.
    pub open spec fn request_limit_of(requested: u32, most: usize) -> int {
        if requested == 0 {
            most as int
        } else if requested as int <= most as int {
            requested as int
        } else {
            most as int
        }
    }

    /// Lean `RTDB.Read.Changes.admittedLimit`, case for case.
    pub open spec fn admitted_limit_of(requested: u32, fallback: usize, most: usize) -> Option<usize> {
        if requested as int > most as int {
            None
        } else if requested == 0 {
            Some(fallback)
        } else {
            Some(requested as usize)
        }
    }
}

/// The number of items a page answering `requested` holds at most, given the page's own bound `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == request_limit_of(requested, most)))]
pub fn request_limit(requested: u32, most: usize) -> usize {
    let requested = requested as usize;
    if requested == 0 || requested > most { most } else { requested }
}

/// The page size a request naming `requested` is admitted with: `fallback` for a zero request, the request itself
/// within the bound `most`, and `None` (a refusal) past it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted_limit_of(requested, fallback, most)))]
pub fn admitted_limit(requested: u32, fallback: usize, most: usize) -> Option<usize> {
    let requested = requested as usize;
    if requested > most {
        None
    } else if requested == 0 {
        Some(fallback)
    } else {
        Some(requested)
    }
}

#[test]
fn a_zero_request_asks_for_the_most_and_any_other_is_cut_to_it() {
    for (requested, most, expected) in [(0, 4096, 4096), (1, 4096, 1), (4096, 4096, 4096), (4097, 4096, 4096), (u32::MAX, 128, 128), (0, 0, 0)] {
        assert_eq!(request_limit(requested, most), expected);
    }
}

#[test]
fn an_admitted_request_takes_the_fallback_for_zero_and_refuses_past_the_bound() {
    for (requested, fallback, most, expected) in
        [(0, 64, 128, Some(64)), (1, 64, 128, Some(1)), (128, 64, 128, Some(128)), (129, 64, 128, None), (u32::MAX, 64, 128, None)]
    {
        assert_eq!(admitted_limit(requested, fallback, most), expected);
    }
}

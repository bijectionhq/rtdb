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
//!
//! A maintained ranked leg sizes its seed reads by `ranked_window` (Lean `RTDB.Read.Changes.rankedKept` and
//! `rankedRead`): it keeps `limit + lookahead` hits and reads one hit past them. That hit names the unseen cutoff, and
//! its presence alone tells whether more hits remain (`rankedRead_tells_more`); a read of only the kept hits cannot
//! tell (`keptRead_cannot_tell`). The sum is taken once, checked, and a window whose read leaves `usize` is refused.
//!
//! A nearest join lists the nearest facts of each left row and never reads the rest of a list later, so it admits a list
//! only by `is_whole_list` (Lean `RTDB.Read.JoinPages.a_whole_list_or_a_full_one`).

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

    /// Lean `RTDB.Read.Changes.rankedKept` and `rankedRead`, refused where the read leaves `usize`.
    pub open spec fn ranked_window_of(limit: usize, lookahead: usize) -> Option<(usize, usize)> {
        if limit as int + lookahead as int + 1 <= usize::MAX as int {
            Some(((limit + lookahead) as usize, (limit + lookahead + 1) as usize))
        } else {
            None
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

/// A maintained ranked leg's window `(kept, read)`: it keeps `limit + lookahead` hits and reads one past them, the
/// hit that names the unseen cutoff and tells whether more remain. `None` (a refusal) when `read` leaves `usize`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ranked_window_of(limit, lookahead)))]
pub fn ranked_window(limit: usize, lookahead: usize) -> Option<(usize, usize)> {
    if lookahead < usize::MAX - limit {
        let kept = limit + lookahead;
        Some((kept, kept + 1))
    } else {
        None
    }
}

/// Whether a list of `rows` hits is the first `limit` hits of its ranking: it is full, or it says that no hit follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (more ==> rows >= limit)))]
pub fn is_whole_list(rows: usize, more: bool, limit: usize) -> bool { !more || rows >= limit }

#[test]
fn a_list_that_names_more_must_be_full() {
    assert!(is_whole_list(2, true, 2) && is_whole_list(1, false, 2) && is_whole_list(0, false, 2));
    assert!(!is_whole_list(1, true, 2) && !is_whole_list(0, true, 1));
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

#[test]
fn a_ranked_window_reads_one_past_what_it_keeps_and_refuses_an_overflowing_read() {
    assert_eq!(ranked_window(10, 5), Some((15, 16)));
    assert_eq!(ranked_window(0, 0), Some((0, 1)));
    assert_eq!(ranked_window(usize::MAX - 2, 1), Some((usize::MAX - 1, usize::MAX)));
    assert_eq!(ranked_window(usize::MAX - 1, 1), None);
    assert_eq!(ranked_window(usize::MAX, 0), None);
}

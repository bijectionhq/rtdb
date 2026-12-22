//! How many index keys the next list of a bounded scan asks for: the one rule that keeps a page of armed row deadlines
//! within its examination budget.
//!
//! A scan may examine at most `scan` keys and lists at most `page` keys at a time. After `examined` keys it asks for the
//! smaller of what the budget has left and a page, and stops when nothing is left. A list that returns fewer keys than
//! it asked for has reached the end of its index. `verification/verus/due_scan` mounts this file; there is no Lean rule
//! (a work bound).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The keys the next list asks for after `examined` of a `scan` budget, at most `page`; zero when the budget is spent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= page,
        examined as int + out as int <= scan as int || out == 0,
        out == 0 <==> (examined >= scan || page == 0),
        examined < scan ==> out as int == (if scan - examined < page { scan - examined } else { page as int }),
))]
pub fn scan_request(scan: usize, examined: usize, page: usize) -> usize {
    if examined >= scan {
        return 0;
    }
    let left = scan - examined;
    if left < page { left } else { page }
}

/// Whether a list that asked for `requested` keys and returned `listed` reached the end of its index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (listed < requested)))]
pub fn list_reached_end(listed: usize, requested: usize) -> bool {
    listed < requested
}

#[test]
fn a_scan_asks_for_what_its_budget_has_left() {
    assert_eq!(scan_request(1024, 0, 128), 128);
    assert_eq!(scan_request(1024, 1000, 128), 24);
    assert_eq!(scan_request(1024, 1024, 128), 0);
    assert_eq!(scan_request(1024, 2000, 128), 0);
    assert!(list_reached_end(23, 24) && !list_reached_end(24, 24));
}

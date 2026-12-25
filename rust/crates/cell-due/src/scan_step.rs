//! How many index keys the next list of a bounded scan asks for: the one rule that keeps a page of armed row deadlines
//! within its examination budget.
//!
//! A scan may examine at most `scan` keys and lists at most `page` keys at a time. After `examined` keys it asks for the
//! smaller of what the budget has left and a page, and stops when nothing is left. One page goes on past its budget: the one
//! that has no place to resume at but the one it began at ([`next_request`]). The page that a list gives says itself
//! whether more keys follow (`rtdb_value::page`). `verification/verus/due_scan` mounts this file; there is no Lean rule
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

/// The keys that the next list asks for in a page that must name where the next page resumes. `named` says whether it has a
/// place to name that lies behind the one it began at. Without one the page asks on past its budget, because the next page
/// would begin at the same place and no page would ever get behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= page,
        named ==> (examined as int + out as int <= scan as int || out == 0),
        out == 0 <==> (page == 0 || (named && examined >= scan)),
))]
pub fn next_request(scan: usize, examined: usize, page: usize, named: bool) -> usize {
    let request = scan_request(scan, examined, page);
    if request == 0 && !named { page } else { request }
}

#[test]
fn a_page_ends_at_its_budget_once_it_has_a_place_to_name() {
    assert_eq!((next_request(8, 6, 4, true), next_request(8, 6, 4, false)), (2, 2));
    assert_eq!((next_request(8, 8, 4, true), next_request(8, 8, 4, false)), (0, 4));
}

#[test]
fn a_scan_asks_for_what_its_budget_has_left() {
    assert_eq!(scan_request(1024, 0, 128), 128);
    assert_eq!(scan_request(1024, 1000, 128), 24);
    assert_eq!(scan_request(1024, 1024, 128), 0);
    assert_eq!(scan_request(1024, 2000, 128), 0);
}

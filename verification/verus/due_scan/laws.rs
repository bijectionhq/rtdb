// The bounded scan of `DueRegisters::armed_row_deadlines` (`rtdb_cell_due::scan_step`): a page of armed row deadlines
// examines at most its `scan` budget of index keys, however its lists come back, except while it has no place to name where
// the next page resumes.
use crate::scan_step::{next_request, scan_request};
use vstd::prelude::*;

verus! {

/// One list of a page: the keys that the store gave, whether it was the last one, and whether the page had a place to name
/// when it asked.
pub struct Listed { pub given: usize, pub last: bool, pub named: bool }

/// Whatever each list returns (at most what it asked for, as the store promises), the keys that a page examined pass its
/// budget only by a list that it asked for without a place to name. `out.1` counts the lists that it asked for.
pub fn a_page_passes_its_budget_only_without_a_place_to_name(scan: usize, page: usize, lists: &Vec<Listed>) -> (out: (usize, usize))
    ensures
        out.1 <= lists@.len(),
        out.0 > scan ==> out.1 > 0 && !lists@[out.1 - 1].named,
{
    let mut examined: usize = 0;
    let mut i: usize = 0;
    while i < lists.len()
        invariant i <= lists@.len(), examined > scan ==> i > 0 && !lists@[i - 1].named,
        decreases lists@.len() - i,
    {
        let list = &lists[i];
        let request = next_request(scan, examined, page, list.named);
        if request == 0 { return (examined, i); }
        let listed = if list.given < request { list.given } else { request };
        // No page lists more keys than can be counted.
        let Some(more) = examined.checked_add(listed) else { return (examined, i); };
        examined = more;
        i = i + 1;
        if list.last { return (examined, i); }
    }
    (examined, i)
}

/// A list that came back whole leaves the scan room to continue only while the budget lasts: a full list of a page
/// whose budget had more than a page left asks again, and one that took the last of the budget asks for nothing.
pub fn a_whole_list_continues_only_within_budget(scan: usize, examined: usize, page: usize)
    requires examined < scan, page > 0,
{
    let request = scan_request(scan, examined, page);
    assert(request > 0);
    assert(examined + request <= scan);
    let next = scan_request(scan, examined + request, page);
    assert((next == 0) == (examined + request >= scan));
}

}

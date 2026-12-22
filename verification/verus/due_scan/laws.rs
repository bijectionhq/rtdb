// The bounded scan of `DueRegisters::armed_row_deadlines` (`rtdb_cell_due::scan_step`): a page of armed row deadlines
// examines at most its `scan` budget of index keys, however its lists come back.
use crate::scan_step::{list_reached_end, scan_request};
use vstd::prelude::*;

verus! {

/// Whatever each list returns (at most what it asked for, as the store promises), the keys a page examines never pass
/// its budget, and a page stops asking once the budget is spent or a list reached the end of its index.
pub fn a_page_examines_at_most_its_budget(scan: usize, page: usize, returned: &Vec<usize>) -> (examined: usize)
    ensures examined <= scan,
{
    let mut examined: usize = 0;
    let mut i: usize = 0;
    while i < returned.len()
        invariant examined <= scan, i <= returned.len(),
        decreases returned.len() - i,
    {
        let request = scan_request(scan, examined, page);
        if request == 0 {
            break;
        }
        let listed = if returned[i] < request { returned[i] } else { request };
        assert(examined + listed <= scan);
        examined = examined + listed;
        if list_reached_end(listed, request) {
            break;
        }
        i = i + 1;
    }
    examined
}

/// A list that came back whole leaves the scan room to continue only while the budget lasts: a full list of a page
/// whose budget had more than a page left asks again, and one that took the last of the budget asks for nothing.
pub fn a_whole_list_continues_only_within_budget(scan: usize, examined: usize, page: usize)
    requires examined < scan, page > 0,
{
    let request = scan_request(scan, examined, page);
    assert(request > 0);
    let whole = list_reached_end(request, request);
    assert(!whole);
    assert(examined + request <= scan);
    let next = scan_request(scan, examined + request, page);
    assert((next == 0) == (examined + request >= scan));
}

}

//! Limits and live window selection for a projected range.

use crate::reader_w48_step::{examines, room};
use vstd::prelude::*;

verus! {

proof fn ordinary_batch_fits(limit: usize, counted: usize, cap: usize, size: usize)
    requires cap > 0, room(Some(limit), counted, cap, None) == Some(size),
    ensures 0 < size <= cap, counted + size <= limit, size == cap || counted + size == limit,
{
}

proof fn search_only_widens_before_first_hit(limit: usize, counted: usize, cap: usize, search: usize)
    requires cap > 0, counted > 0,
    ensures room(Some(limit), counted, cap, Some(search)) == room(Some(limit), counted, cap, None),
{
}

proof fn spent_search_respects_zero_limit(cap: usize, search: usize)
    requires cap > 0, search > cap,
    ensures
        room(Some(0), 0, cap, Some(search)) == None,
        room(Some(1), 0, cap, Some(search)) == Some(search),
{
}

proof fn live_closure_refines_prefix(selected: bool, admitted: bool)
    requires examines(Some(selected), admitted),
    ensures selected, examines(None, admitted),
{
}

}

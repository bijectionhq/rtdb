// The page request limit (Lean `RTDB.Read.Changes.requestLimit`): what the paging callers in `typed`
// (`query::effective_limit`, ranked `at_position`, change `group_limit` and `byte_limit`) rely on.
use crate::request_limit::request_limit;
use vstd::prelude::*;

verus! {

/// A page never holds more than its bound, whatever was requested.
pub fn a_page_never_exceeds_its_bound(requested: u32, most: usize) {
    let limit = request_limit(requested, most);
    assert(limit <= most);
}

/// A nonzero request is never exceeded.
pub fn a_nonzero_request_is_never_exceeded(requested: u32, most: usize)
    requires requested != 0,
{
    let limit = request_limit(requested, most);
    assert(limit as int <= requested as int);
}

/// A nonzero request within the bound is answered exactly.
pub fn a_request_within_the_bound_is_exact(requested: u32, most: usize)
    requires requested != 0, requested as int <= most as int,
{
    let limit = request_limit(requested, most);
    assert(limit as int == requested as int);
}

/// A zero request asks for the most a page may hold.
pub fn a_zero_request_asks_for_the_bound(most: usize) {
    let limit = request_limit(0, most);
    assert(limit == most);
}

/// A positive bound never sizes a page at zero, so a paging reader always advances.
pub fn a_positive_bound_never_sizes_an_empty_page(requested: u32, most: usize)
    requires most > 0,
{
    let limit = request_limit(requested, most);
    assert(limit > 0);
}

}

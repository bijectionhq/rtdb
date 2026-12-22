// The page request limit (Lean `RTDB.Read.Changes.requestLimit`): what the paging callers in `typed`
// (`query::effective_limit`, ranked `at_position`, change `group_limit`, `event_limit` and `byte_limit`) rely on,
// and its refusing form `admitted_limit` (Lean `admittedLimit`) that adapter-server's page decoders rely on.
use crate::request_limit::{admitted_limit, request_limit};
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

/// A request past the bound is refused, never cut.
pub fn a_request_past_the_bound_is_refused(requested: u32, fallback: usize, most: usize)
    requires requested as int > most as int,
{
    let admitted = admitted_limit(requested, fallback, most);
    assert(admitted matches None);
}

/// A zero request is admitted with the page's fallback.
pub fn a_zero_request_takes_the_fallback(fallback: usize, most: usize) {
    let admitted = admitted_limit(0, fallback, most);
    assert(admitted == Some(fallback));
}

/// A nonzero request within the bound is admitted exactly.
pub fn an_admitted_request_is_exact(requested: u32, fallback: usize, most: usize)
    requires requested != 0, requested as int <= most as int,
{
    let admitted = admitted_limit(requested, fallback, most);
    assert(admitted == Some(requested as usize));
}

/// With its fallback within the bound, an admitted page never exceeds the bound.
pub fn an_admitted_page_never_exceeds_its_bound(requested: u32, fallback: usize, most: usize)
    requires fallback <= most,
{
    let admitted = admitted_limit(requested, fallback, most);
    if let Some(limit) = admitted {
        assert(limit <= most);
    }
}

}

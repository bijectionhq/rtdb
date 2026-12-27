//! Composition of the request shape and read mode checks for joins.

use vstd::prelude::*;

verus! {

fn query_options_exclude_a_join(queries: usize, report_work: bool, page_limit: bool, unwitnessed: bool, speculative: bool)
    requires queries > 0 || report_work || page_limit,
{
    let allowed = crate::data_step::join_read(queries, unwitnessed, report_work, page_limit, speculative);
    assert(!allowed);
}

fn a_lone_join_needs_a_committed_unwitnessed_read(unwitnessed: bool, speculative: bool) {
    let allowed = crate::data_step::join_read(0, unwitnessed, false, false, speculative);
    assert(allowed <==> unwitnessed && !speculative);
}

}

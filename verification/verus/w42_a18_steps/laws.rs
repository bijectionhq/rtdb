//! Composition of the request shape and read mode checks for joins.

use vstd::prelude::*;

verus! {

proof fn query_options_exclude_a_join(queries: usize, report_work: bool, page_limit: bool, unwitnessed: bool, speculative: bool)
    requires queries > 0 || report_work || page_limit,
    ensures !admitted(standalone(queries, report_work, page_limit), unwitnessed, speculative),
{
}

proof fn a_lone_join_needs_a_committed_unwitnessed_read(unwitnessed: bool, speculative: bool)
    ensures admitted(standalone(0, false, false), unwitnessed, speculative) <==> (unwitnessed && !speculative),
{
}

}

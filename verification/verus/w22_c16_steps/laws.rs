//! Composition laws for the production decisions mounted here.

use crate::{client_write_step, cold_archive_step, domain_media_step, gate, planner_step, set_step};
use vstd::prelude::*;

verus! {

fn a_bound_table_refuses_a_typed_put(named: gate::Named) -> (allowed: bool)
    requires named.bound,
    ensures !allowed,
{
    let owner = gate::owner_of(named);
    client_write_step::typed_permission(owner, gate::Act::Put)
}

proof fn a_branch_extends_to_a_legal_depth(depth: usize)
    requires planner_step::expandable(depth),
    ensures planner_step::fits((depth + 1) as usize),
{
}

proof fn a_shared_prefix_is_symmetric(a: Seq<u8>, b: Seq<u8>)
    ensures planner_step::agrees(a, b) == planner_step::agrees(b, a),
{
}

proof fn begin_is_checked_exactly_when_reported(declared: set_step::Declared)
    ensures set_step::begins(declared) == set_step::tag(declared, true, false),
{
    match declared {
        set_step::Declared::Begin => {},
        set_step::Declared::SetTransaction => {},
    }
}

fn a_confirmation_and_a_binding_disagree_only_for_an_unbound_pool(bound: Option<(bool, u64)>) {
    let confirmed = domain_media_step::confirmation(bound);
    let binding = domain_media_step::binding(bound);
    assert((binding is Ok && confirmed is Err) <==> bound is None);
    assert(binding matches Err(other) ==> confirmed == Err(Some(other)));
}

proof fn an_unresolved_census_cannot_establish_a_stop(complete: bool, unresolved: usize)
    requires unresolved > 0,
    ensures !domain_media_step::readable(complete, unresolved),
{
}

proof fn the_latest_run_is_covered_exactly_when_both_are(held: u64, found: u64, marker: u64)
    ensures cold_archive_step::under(cold_archive_step::latest(held, found), marker)
        <==> (cold_archive_step::under(held, marker) && cold_archive_step::under(found, marker)),
{
}

}

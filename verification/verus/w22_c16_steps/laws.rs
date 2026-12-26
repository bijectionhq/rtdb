//! Composition laws for the production decisions mounted here.

use crate::{
    client_write_step, cold_archive_step, descendant_step, domain_media_step, gate, member_step,
    planner_step, set_step,
};
use vstd::prelude::*;

verus! {

proof fn binding_a_put_removes_hold_authority()
    ensures
        client_write_step::permitted(gate::Owner::Hold, client_write_step::put_action(false)),
        !client_write_step::permitted(gate::Owner::Hold, client_write_step::put_action(true)),
{
}

fn policy_refusal_precedes_authentication(permission: bool, unauthenticated: bool, unsupported: bool) {
    let protected = descendant_step::denied(permission, unauthenticated);
    let refusal = descendant_step::failure(true, protected, unsupported);
    assert(refusal is Replication);
    let other = descendant_step::failure(false, protected, unsupported);
    assert(other is Protected <==> (permission || unauthenticated));
}

fn probe_never_outlives_either_grant(deadline: i64, expiry: i64) {
    let end = descendant_step::probe_expiry(deadline, expiry);
    assert(end <= deadline && end <= expiry);
    assert(end == deadline || end == expiry);
}

fn a_repeated_issuer_cannot_replace_its_mark(issuer: u128, first: u64, next: u64) {
    let point = member_step::read_probe_point(Some(issuer), Some(next));
    assert(point == Some((issuer, next)));
    let fresh = descendant_step::new_issuer(Some(first));
    assert(!fresh);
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

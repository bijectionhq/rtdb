//! Composition of allocation bounds, admission decisions and wire forms.

use crate::{allocation_step, funding, ingress_step};
use vstd::prelude::*;

verus! {

fn result_projection_covers_the_plan_name_and_owned_type(prior: usize, ty: usize, name: usize) {
    let projected = funding::schema_bound(prior, ty, name);
    let named = allocation_step::scan_column_name(name);
    let owned = allocation_step::owned_bytes(ty);
    if let Some(total) = projected {
        assert(named is Some && owned is Some);
        if let (Some(n), Some(t)) = (named, owned) {
            assert(total == prior + n + 2 * t);
        }
    }
}

fn settling_a_smaller_field_keeps_the_projection(prior: usize, ty: usize, name: usize, field: usize)
    requires field + 32 <= (ty + name) * 8 + 1024,
{
    let projected = funding::schema_bound(prior, ty, name);
    let settled = funding::schema_bytes(prior, field);
    if let Some(bound) = projected {
        assert(settled is Some);
        if let Some(used) = settled { assert(prior <= used <= bound); }
    }
}

fn a_relayout_charges_only_the_source_buffers_it_keeps(array: usize, owner: usize) {
    let relaid = funding::relayout(Some((array, owner)));
    let parts = funding::admission(relaid);
    assert(parts == (Some(array), Some(owner), false));
    let (unchanged, scratch, charge) = funding::conformed::<_, _, usize, _>(array, 0usize, owner);
    assert(unchanged == array && scratch == 0);
    let shared = funding::admission(charge);
    assert(shared == (None, Some(owner), true));
    let copied = funding::mixed_copy::<_, _, usize, usize, usize>(Ok(Some((array, owner))));
    assert(copied is Some);
    if let Some((values, paid, separate)) = copied {
        assert(values == array && paid == owner);
        let fresh = funding::admission(separate);
        assert(fresh == (None, None, false));
    }
}

proof fn releasing_a_permit_removes_only_the_last_pool_entry(used: int)
    requires used > 0,
    ensures ingress_step::empty(ingress_step::after_close(used)) <==> used == 1,
{
}

proof fn a_closed_node_has_no_reply()
    ensures !ingress_step::has_reply(0),
{
}

}

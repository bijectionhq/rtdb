//! Composition of allocation bounds, admission decisions and wire forms.

use crate::{allocation_step, custody_edep_step, fences_step, funding, head_annex_step, ingress_step};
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

proof fn enrollment_requires_a_matching_register_and_ledger(
    namespace: bool, actual: (u128, u64), expected: (u128, u64), registered: bool,
)
    requires
        fences_step::authorized(namespace, fences_step::agrees(actual, Some(expected))),
        fences_step::covered(true, registered),
    ensures namespace, actual == expected, registered,
{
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

proof fn a_first_observation_may_record_zero(at: u64)
    requires at > 0,
    ensures custody_edep_step::later(None, at), custody_edep_step::higher(None, 0),
{
}

proof fn skipping_an_intermediate_observation_preserves_both_orders(
    a: (u64, u64), b: (u64, u64), c: (u64, u64),
)
    requires
        custody_edep_step::later(Some(a.0), b.0), custody_edep_step::higher(Some(a.1), b.1),
        custody_edep_step::later(Some(b.0), c.0), custody_edep_step::higher(Some(b.1), c.1),
    ensures custody_edep_step::later(Some(a.0), c.0), custody_edep_step::higher(Some(a.1), c.1),
{
}

/// A nonempty tag keeps even an empty encoded body distinct from the default control.
fn tagged_standing_round_trip(tag: &[u8], body: &[u8])
    requires tag@.len() > 0, tag@.len() + body@.len() <= usize::MAX,
{
    let mut encoded = Vec::new();
    encoded.extend_from_slice(tag);
    encoded.extend_from_slice(body);
    proof {
        assert(encoded@ =~= tag@ + body@);
        assert(encoded@.take(tag@.len() as int) =~= tag@);
    }
    let decoded = head_annex_step::standing_payload(encoded.as_slice(), tag);
    assert(decoded is Some && decoded != Some(None));
    if let Some(Some(opened)) = decoded {
        assert(opened@ =~= encoded@.skip(tag@.len() as int));
        assert(encoded@.skip(tag@.len() as int) =~= body@);
        assert(opened@ == body@);
    }
}

fn inline_collection_and_retained_slots_round_trip(section: usize, retained: bool)
    requires section == 0 || section == 8 || section == 24,
{
    let digest = if retained { 32usize } else { 0usize };
    let total = section + digest;
    let prefix = head_annex_step::collection_prefix(total);
    assert(prefix == Some(section));
    if let Some(width) = prefix {
        assert(width <= total && total - width == digest);
    }
}

proof fn neutral_append_tags_round_trip(present: bool)
    ensures head_annex_step::parsed(head_annex_step::tag(present)) == Some(present),
{
}

proof fn accepted_neutral_tags_are_canonical(byte: u8, present: bool)
    requires head_annex_step::parsed(byte) == Some(present),
    ensures head_annex_step::tag(present) == byte,
{
}

}

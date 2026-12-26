//! Composition laws for the production decisions.

use crate::{
    family, name_validation_step as names, ordered_index_key_step as keys, reservation_step as reservation,
    scalar_key_step as scalar, schema_step as schema, visibility_step as visibility,
};
use vstd::prelude::*;

verus! {

proof fn family_claim_round_trip(claim: family::Family)
    ensures family::reading(family::written(claim)) == Some(claim),
{
    keys::read_family(family::written(claim), claim);
}

fn family_claim_bytes(claim: family::Family) {
    let bytes = claim.code();
    let read = family::Family::of_code(bytes);
    proof { family_claim_round_trip(claim); }
    assert(read == Some(claim));
}

fn ordered_scale_round_trip(scale: i8) {
    let byte = keys::encode_scale(scale);
    let read = keys::decode_scale(byte);
    proof { keys::scale_in_order(scale, read); }
    assert(read == scale);
}

proof fn extensions_cannot_bind_plain_storage(same: bool, valid: bool)
    ensures !scalar::binds(same, scalar::plain(true, valid)),
{
}

proof fn boolean_statistics_distinguish_values(a: bool, b: bool)
    ensures scalar::boolean(a) == scalar::boolean(b) ==> a == b,
{
}

proof fn nullable_union_keeps_its_value_legs(total: usize, present: usize)
    requires total == present + 1, schema::dense(present),
    ensures
        schema::has_null(total, present),
        schema::count(total, schema::has_null(total, present)) == present,
        schema::count(total, true) >= 2,
{
}

proof fn type_checks_require_a_generation(expired: bool, changes: usize)
    requires visibility::checks(expired, changes),
    ensures visibility::generation(expired), changes > 0,
{
}

proof fn a_decision_never_hides_a_redaction(governed: bool, needs: bool)
    ensures !visibility::redacted(false, !visibility::label(governed, needs)),
{
}

proof fn admitted_guard_round_trip(guard: usize, size: u64, limit: u64)
    requires reservation::encodable(guard, size, limit),
    ensures reservation::restored(guard as u32, size, limit) == Some(guard),
{
}

proof fn a_finished_run_has_no_next_byte(at: usize, len: usize)
    requires names::finished(at, len),
    ensures !names::readable(at, len),
{
}

proof fn a_possible_zone_has_room_for_both_numbers(len: usize)
    requires names::possible_zone(len),
    ensures names::readable(1, len), names::readable(5, len),
{
}

}

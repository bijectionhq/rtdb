//! Composition of the production decisions.

use crate::{
    assembly_step, float_text_step, damaged_receipts_step, retirement_step, compartment_step, held_query_delivery_step,
};
use vstd::prelude::*;

verus! {


proof fn fixed_places_bound_padding(dot: int, leading: int, power: int)
    requires float_text_step::fixed(float_text_step::power_of(dot, leading, power)),
    ensures -2 <= dot - leading + power <= 7,
{
}

proof fn other_kinds_require_restoration<T>(name: bool, read: (T, T), remove: (T, T))
    ensures damaged_receipts_step::guidance(damaged_receipts_step::unsupported(name, false), read, remove)
        == (read.1, remove.1),
{
}

proof fn changed_digest_retires_root(old: retirement_step::Root, next: retirement_step::Root)
    requires retirement_step::names_match(old, next), !(old.2@ =~= next.2@),
    ensures retirement_step::replaced(Some(old), next),
{
}

proof fn both_inputs_preserve_unit(key: Seq<u8>, object: Seq<u8>, lineage: Seq<u8>, unit: Seq<u8>, i: int)
    requires key.len() == 33, object.len() == 20, lineage.len() == 16, unit.len() == 32, 0 <= i < 32,
    ensures compartment_step::key_byte(key, lineage, unit, 49 + i)
        == compartment_step::scope_byte(object, unit, 20 + i),
{
}

proof fn confirmed_or_failed_lookup_is_preserved<E>(result: Result<bool, E>)
    ensures held_query_delivery_step::answer(held_query_delivery_step::evidence(result)) == result,
{
}

proof fn no_lookup_after_failed_delivery<A, L, E>(error: E, lost: L)
    ensures match held_query_delivery_step::request::<A, L, E>(Err(error), lost) {
        held_query_delivery_step::Action::Report(finding) => held_query_delivery_step::answer(finding) == Err(error),
        held_query_delivery_step::Action::Inspect(_, _) => false,
    },
{
}

}

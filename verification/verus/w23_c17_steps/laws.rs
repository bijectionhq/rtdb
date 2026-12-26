//! Composition of allocation bounds, admission decisions and wire forms.

use vstd::prelude::*;

verus! {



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

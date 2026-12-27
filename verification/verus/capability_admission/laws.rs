use crate::production::{allows, copy_actor_bound, covers};
use vstd::prelude::*;

verus! {
    pub proof fn foreign_pool_refuses(granted: u16, required: u16)
        ensures !allows(false, true, true, true, granted, required),
    {}

    pub proof fn unsigned_pool_refuses(granted: u16, required: u16)
        ensures !allows(true, false, true, true, granted, required),
    {}

    pub proof fn missing_or_uncovered_birth_refuses(granted: u16, required: u16)
        ensures
            !allows(true, true, false, true, granted, required),
            !allows(true, true, true, false, granted, required),
    {}

    pub proof fn one_bit_of_a_compound_demand_is_insufficient()
        ensures
            !allows(true, true, true, true, 0x0001, 0x0003),
            !allows(true, true, true, true, 0xffff, 0x0000),
    {
        assert(0x0001u16 & 0x0003u16 == 0x0001u16) by (bit_vector);
    }

    pub proof fn deny_rollback_even_during_an_unrelated_advance(
        admitted_cell: u64, admitted_signer: u64, current_cell: u64, current_signer: u64,
    )
        requires current_cell < admitted_cell || current_signer < admitted_signer,
        ensures !covers(true, (admitted_cell, admitted_signer), (current_cell, current_signer)),
    {}

    pub proof fn changed_use_refuses_at_even_a_newer_position(
        admitted: (u64, u64), observed: (u64, u64),
    )
        ensures !covers(false, admitted, observed),
    {}

    fn copy_export_requires_exact_rights_unrestricted_scope_and_member_key(rights: u16, other: u16)
        requires rights != other,
    {
        let wrong_rights = copy_actor_bound(other, rights, true, true);
        let restricted = copy_actor_bound(rights, rights, false, true);
        let foreign_key = copy_actor_bound(rights, rights, true, false);
        let admitted = copy_actor_bound(rights, rights, true, true);
        assert(!wrong_rights && !restricted && !foreign_key && admitted);
    }
}

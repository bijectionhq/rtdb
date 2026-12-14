use crate::production::{allows, covers};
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
    {}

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

    fn reaction_refuses_each_terminal_tombstone_at_the_accepted_position(position: u64) {
        let actor = crate::production::reaction_live(true, true, position, position, true, false);
        let grant = crate::production::reaction_live(true, true, position, position, false, true);
        assert(!actor && !grant);
    }

    fn reaction_needs_the_same_exact_event_and_current_authority() {
        let different_event = crate::production::reaction_live(false, true, 2, 3, false, false);
        let different_authority = crate::production::reaction_live(true, false, 2, 3, false, false);
        let rolled_back = crate::production::reaction_live(true, true, 3, 2, false, false);
        assert(!different_event && !different_authority && !rolled_back);
    }
}

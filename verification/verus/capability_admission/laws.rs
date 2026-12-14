use crate::production::{ReactionDecision, allows, covers, reaction_decision, write_admission};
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
        let actor = reaction_decision(true, true, position, position, true, false);
        let grant = reaction_decision(true, true, position, position, false, true);
        assert(actor == ReactionDecision::Revoked && grant == ReactionDecision::Revoked);
    }

    fn reaction_needs_the_same_exact_event_and_current_authority() {
        let different_event = reaction_decision(false, true, 2, 3, false, false);
        let different_authority = reaction_decision(true, false, 2, 3, false, false);
        let rolled_back = reaction_decision(true, true, 3, 2, false, false);
        assert(different_event == ReactionDecision::Unverified);
        assert(different_authority == ReactionDecision::Unverified);
        assert(rolled_back == ReactionDecision::Unverified);
    }

    fn a_definite_revocation_requires_the_current_matching_observation(admitted: u64, accepted: u64)
        requires accepted < admitted,
    {
        let stale = reaction_decision(true, true, admitted, accepted, true, true);
        let foreign = reaction_decision(true, false, admitted, admitted, true, true);
        assert(stale == ReactionDecision::Unverified && foreign == ReactionDecision::Unverified);
    }

    fn write_provenance_needs_a_write_permit_its_exact_actor_and_observed_position(position: u64, other: u64)
        requires position != other,
    {
        let read_only = write_admission(false, true, position, position);
        let foreign_actor = write_admission(true, false, position, position);
        let other_position = write_admission(true, true, other, position);
        let admitted = write_admission(true, true, position, position);
        assert(!read_only && !foreign_actor && !other_position && admitted);
    }
}

use crate::production::{RecordedWriteDecision, allows, covers, recorded_write_decision, write_admission};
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

    fn reaction_refuses_each_terminal_tombstone_at_the_accepted_position(position: u64) {
        let actor = recorded_write_decision(true, true, true, position, position, true, false, false);
        let grant = recorded_write_decision(true, true, true, position, position, false, true, false);
        assert(actor == RecordedWriteDecision::Revoked && grant == RecordedWriteDecision::Revoked);
    }

    fn reaction_needs_the_same_exact_event_and_current_authority() {
        let different_event = recorded_write_decision(false, true, true, 2, 3, false, false, false);
        let different_realm = recorded_write_decision(true, false, true, 2, 3, false, false, false);
        let different_authority = recorded_write_decision(true, true, false, 2, 3, false, false, false);
        assert(different_event == RecordedWriteDecision::Anomalous);
        assert(different_realm == RecordedWriteDecision::Anomalous);
        assert(different_authority == RecordedWriteDecision::Anomalous);
    }

    fn reaction_waits_for_a_lagging_observation_and_fails_other_authority(admitted: u64, accepted: u64)
        requires accepted < admitted,
    {
        let lagging = recorded_write_decision(true, true, true, admitted, accepted, true, true, true);
        let foreign = recorded_write_decision(true, true, false, admitted, admitted, true, true, true);
        assert(lagging == RecordedWriteDecision::Lagging && foreign == RecordedWriteDecision::Anomalous);
    }

    fn a_definite_revocation_requires_the_current_matching_observation(admitted: u64, accepted: u64)
        requires accepted < admitted,
    {
        let stale = recorded_write_decision(true, true, true, admitted, accepted, true, true, false);
        let foreign = recorded_write_decision(true, true, false, admitted, admitted, true, true, false);
        assert(stale != RecordedWriteDecision::Revoked && foreign != RecordedWriteDecision::Revoked);
    }

    fn a_recorded_withdrawal_revokes_a_configured_source(position: u64) {
        let withdrawn = recorded_write_decision(true, true, true, position, position, false, false, true);
        let covered = recorded_write_decision(true, true, true, position, position, false, false, false);
        assert(withdrawn == RecordedWriteDecision::Revoked && covered == RecordedWriteDecision::Admitted);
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

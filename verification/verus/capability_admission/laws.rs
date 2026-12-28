use crate::policy::{Agreement, PolicyVersions, ZERO_DIGEST, agreement, next_revision};
use crate::production::{CopyActor, allows, copy_actor_bound, copy_export_rights, covers};
use crate::rights::{Right, RightSet};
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
        admitted: PolicyVersions, current: PolicyVersions,
    )
        requires current.cell < admitted.cell || current.signer < admitted.signer,
        ensures !covers(true, admitted, current),
    {}

    pub proof fn changed_use_refuses_at_even_a_newer_position(
        admitted: PolicyVersions, observed: PolicyVersions,
    )
        ensures !covers(false, admitted, observed),
    {}

    fn a_new_revision_is_current_only_for_its_own_digest(
        version: u64, digest: [u8; 32], asked: &[u8; 32],
    ) -> (out: Agreement)
        requires version < u64::MAX, digest@ != ZERO_DIGEST@,
        ensures
            out is Current <==> asked@ == digest@,
            out is Drift <==> asked@ != digest@,
    {
        let recorded = next_revision(version, None, digest);
        agreement(true, recorded, asked)
    }

    fn copy_export_requires_exact_rights_unrestricted_scope_and_member_key(
        other: RightSet, verified: &[u8; 32], foreign: [u8; 32],
    )
        requires
            other.mask() != ((1u16 << Right::Read.place()) | (1u16 << Right::Export.place())),
            foreign@ != verified@,
    {
        let rights = copy_export_rights();
        let actor = CopyActor::Key(*verified);
        let wrong_rights = copy_actor_bound(other, true, &actor, verified);
        let restricted = copy_actor_bound(rights, false, &actor, verified);
        let foreign_key = copy_actor_bound(rights, true, &CopyActor::Key(foreign), verified);
        let admitted = copy_actor_bound(rights, true, &actor, verified);
        assert(!wrong_rights && !restricted && !foreign_key && admitted);
    }
}

//! Composition laws for the decisions used by the five production callers.

use crate::disposal_step::{Evidence, Operation};
use crate::{disposal_step, domain_w29_step, host_domain_w29_step, terminal_w29_step};
use vstd::prelude::*;

verus! {

/// What speaks for a region also speaks for each member of it, and of a parent end only the second holds.
proof fn a_region_covers_its_members(evidence: Evidence)
    ensures
        disposal_step::speaks_for_region(evidence) ==> disposal_step::speaks_for_member(evidence),
        disposal_step::speaks_for_member(evidence) && !disposal_step::speaks_for_region(evidence)
            ==> evidence is ParentEnd,
{
}

/// No exemption of a target and no release to dispose of data rewinds a managed database.
proof fn only_its_owner_rewinds_a_managed_database(evidence: Evidence)
    requires disposal_step::admitted(false, Operation::Restore, evidence),
    ensures evidence == (Evidence::Suspension { by_owner: true }),
{
}

/// What a managed database admits, a standalone one admits too.
proof fn custody_only_takes_away(operation: Operation, evidence: Evidence)
    requires disposal_step::admitted(false, operation, evidence),
    ensures disposal_step::admitted(true, operation, evidence),
{
}

/// The evidence that settles a loss speaks for its whole region, unless the database is standalone and exempt.
proof fn a_managed_loss_is_settled_for_its_region(evidence: Evidence)
    requires disposal_step::admitted(false, Operation::Loss, evidence),
    ensures disposal_step::speaks_for_region(evidence),
{
}

/// An order that answers one fence answers no other, so a head that moved on refuses it.
proof fn an_order_answers_one_fence(told: Option<u64>, read: Option<u64>, one: Option<u64>, other: Option<u64>)
    requires disposal_step::answers(told, read, one), disposal_step::answers(told, read, other),
    ensures one == other,
{
}



}

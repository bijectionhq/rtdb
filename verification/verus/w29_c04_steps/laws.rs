//! Composition laws for the decisions used by the five production callers.

use crate::disposal_step::{Evidence, Operation};
use crate::{disposal_step, domain_w29_step, host_domain_w29_step, terminal_w29_step};
use vstd::prelude::*;

verus! {

/// What speaks for a relative orders a drop under any custody, and never a rewind.
proof fn what_covers_a_relative_only_drops(standalone: bool, evidence: Evidence)
    requires disposal_step::speaks_for_member(evidence),
    ensures
        disposal_step::admitted(standalone, Operation::Drop, evidence),
        !disposal_step::admitted(standalone, Operation::Restore, evidence),
{
}

/// No exemption of a target and no statement about the end of data rewinds a managed database.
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

/// An order that answers one fence answers no other, so a head that moved on refuses it.
proof fn an_order_answers_one_fence(told: Option<u64>, one: Option<u64>, other: Option<u64>)
    requires disposal_step::answers(told, one), disposal_step::answers(told, other),
    ensures one == other,
{
}



}

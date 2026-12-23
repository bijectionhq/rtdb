// Whose databases a hosted caller can order, copy and hear of.
use crate::reach_step::{reaches, Born, Wants};
use vstd::prelude::*;

verus! {

/// No grant, however wide, reaches a database whose audience does not hold the caller.
pub fn coverage_is_no_audience(born: Born)
    requires !born.admits, born.attached,
{
    let order = reaches(true, Some(born), Wants::Order);
    let source = reaches(true, Some(born), Wants::Source);
    let named = reaches(true, Some(born), Wants::ForkName);
    assert(!order && !source && !named);
}

/// A hosted caller gets the same answer for an unknown database as for one of another tenant.
pub fn an_unknown_database_is_answered_as_one_of_another_tenant(born: Born, wants: Wants)
    requires !born.admits, born.attached,
{
    let unknown = reaches(true, None, wants);
    let foreign = reaches(true, Some(born), wants);
    assert(unknown == foreign);
}

/// An order needs the audience and the grant together.
pub fn an_order_needs_both(born: Born) {
    let out = reaches(true, Some(born), Wants::Order);
    assert(out ==> born.admits && born.covers);
}

}

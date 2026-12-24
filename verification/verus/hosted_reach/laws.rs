// Whose databases a hosted caller can order, copy and hear of.
use crate::reach_step::{birth_told, reaches, split_goes_on, BirthTold, Born, Wants};
use vstd::prelude::*;

verus! {

/// No grant, however wide, reaches a database whose audience does not hold the caller.
pub(crate) fn coverage_is_no_audience(born: Born)
    requires !born.admits, born.attached,
{
    let order = reaches(true, Some(born), Wants::Order);
    let source = reaches(true, Some(born), Wants::Source);
    let named = reaches(true, Some(born), Wants::ForkName);
    assert(!order && !source && !named);
}

/// A hosted caller gets the same answer for an unknown database as for one of another tenant.
pub(crate) fn an_unknown_database_is_answered_as_one_of_another_tenant(born: Born, wants: Wants)
    requires !born.admits, born.attached,
{
    let unknown = reaches(true, None, wants);
    let foreign = reaches(true, Some(born), wants);
    assert(unknown == foreign);
}

/// A refused birth and a split say the same of an unknown database as of one of another tenant.
pub(crate) fn a_refused_birth_and_a_split_tell_nobody_of_a_foreign_database(born: Born)
    requires !born.admits, born.attached,
{
    let unknown = reaches(true, None, Wants::Order);
    let foreign = reaches(true, Some(born), Wants::Order);
    let told_unknown = birth_told(Some(unknown));
    let told_foreign = birth_told(Some(foreign));
    assert(told_unknown is Unreached && told_foreign is Unreached);
    let source_unknown = reaches(true, None, Wants::Source);
    let source_foreign = reaches(true, Some(born), Wants::Source);
    let goes_unknown = split_goes_on(Some(source_unknown));
    let goes_foreign = split_goes_on(Some(source_foreign));
    assert(!goes_unknown && !goes_foreign);
}

/// An order needs the audience and the grant together.
pub(crate) fn an_order_needs_both(born: Born) {
    let out = reaches(true, Some(born), Wants::Order);
    assert(out ==> born.admits && born.covers);
}

}

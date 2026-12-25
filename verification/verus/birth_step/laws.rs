//! What a birth owes to the database before it.

use crate::birth_step::{Birth, Descent, Family, Named, Stray, family_of};
use vstd::prelude::*;

verus! {

/// BIRTH-STEP-1: only a root that names no database before its own is born without an admission. The successor of a lost fork
/// is admitted by the lost one, whose place it takes, and not by the parent whose files it reads.
fn a_named_predecessor_admits_the_birth<P: Copy, F: Copy>(named: Named<P, F>)
{
    let birth = Birth::of(named);
    let parent = birth.parent();
    assert(birth is Founder <==> named.predecessor() is None);
    assert(named matches Named::Selected { lost: Some(lost), .. } ==> parent == Some(lost));
}

/// The founder that the record of `child` leads to, where `founders` are those of the databases before it.
spec fn founder_of(child: u128, family: Family, founders: spec_fn(u128) -> Option<u128>) -> Option<u128> {
    match family {
        Family::Founds => Some(child),
        Family::Joins(member) => founders(member),
        Family::Inherits(founder) => Some(founder),
    }
}

/// BIRTH-STEP-2: a database is recorded in the family of the one that it follows, and founds one only where it follows nobody. So
/// it reads what that family wrote, and an erase of the family reaches it.
fn a_child_keeps_the_family(
    child: u128, descent: Descent, recorded: Option<u128>, Ghost(before): Ghost<Option<u128>>,
    Ghost(founders): Ghost<spec_fn(u128) -> Option<u128>>,
) -> (out: Result<Family, Stray>)
    requires
        match descent {
            Descent::Alone | Descent::Cut => before is None,
            Descent::After(member) => before == Some(member),
            Descent::Imported { lost, .. } => (lost <==> before is Some) && (lost ==> recorded == founders(before->Some_0)),
        },
    ensures
        out matches Ok(family) ==> {
            &&& before matches Some(one) ==> founder_of(child, family, founders) == founders(one)
            &&& family is Founds <==> descent is Alone
        },
{
    family_of(child, descent, recorded)
}

}

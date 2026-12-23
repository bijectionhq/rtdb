//! What a birth owes to the database before it.

use crate::birth_step::{Birth, Named};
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

}

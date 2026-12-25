//! One ordinal goes to one object.

use crate::ordinal_step::{allot, stored};
use vstd::prelude::*;

verus! {

/// Two objects that a publication gives an ordinal, one after the other, have two.
fn two_objects_have_two_ordinals(next: u32)
{
    if let Some((first, after)) = allot(next) {
        if let Some((second, _)) = allot(after) {
            assert(first < second);
        }
    }
}

/// A publication that lost never keeps its own ordinal for the object.
fn a_beaten_upload_is_not_its_own(shared: bool, own_ordinal: bool)
{
    let found = stored(true, shared, false, own_ordinal);
    assert(!(found is Own));
}

}

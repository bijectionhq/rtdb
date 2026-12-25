//! A stored unit names the key of its seal, and no other.

use crate::locator::{decode, encode, locator, Located};
use vstd::prelude::*;

verus! {

/// A reader takes the keyring and the object that the unit was sealed under.
fn a_unit_is_opened_under_its_own_seal(sealed: Located) {
    let bytes = encode(&sealed);
    proof { assert(bytes@ == locator(sealed.lineage@, sealed.keyring@, sealed.object)); }
    let read = decode(&bytes);
    assert(read.lineage@ == sealed.lineage@ && read.keyring@ == sealed.keyring@ && read.object == sealed.object);
}

/// Two seals never share a locator, so the bytes that the pages are bound to tell them apart.
fn two_seals_have_two_locators(one: Located, other: Located)
    requires one.lineage@ != other.lineage@ || one.keyring@ != other.keyring@ || one.object != other.object,
{
    let first = encode(&one);
    let second = encode(&other);
    let read = decode(&first);
    proof {
        assert(first@ == locator(one.lineage@, one.keyring@, one.object));
        assert(second@ == locator(other.lineage@, other.keyring@, other.object));
    }
    assert(first@ != second@);
}

}

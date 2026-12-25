// What the step of the hash keeps apart.

use crate::hash_step::combine;
use vstd::prelude::*;

verus! {

/// Equal members give equal hashes, and another last member gives another hash.
fn the_last_member_counts(current: u32, left: u32, right: u32) {
    let (a, b) = (combine(current, left), combine(current, right));
    assert((a == b) == (left == right));
}

}

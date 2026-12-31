//! What follows from the position of a birth record.

use crate::own_birth::*;
use vstd::prelude::*;

verus! {

/// A birth record never opens a cut that is later than the one it states, so what it is said to hold is true of its bytes.
fn a_birth_opens_no_later_cut(stated: u64, cut: u64) -> (out: BirthWord)
    ensures !(out is Silent) ==> cut <= stated,
{
    says(stated, cut)
}

}

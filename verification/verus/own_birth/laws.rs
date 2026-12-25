//! What follows from the position of a birth record.

use crate::own_birth::*;
use vstd::prelude::*;

verus! {

/// No entry below the segment that starts at the birth is read from this database's log. It is another database's, if any.
fn nothing_below_the_birth_is_this_databases(base: u64, at: u64, head: u64, floor: u64, edge: Option<u64>) -> (out: (bool, bool))
    requires at < base,
    ensures out.0 ==> !out.1,
{
    (starts_at_birth(base, edge), readable(at, head, floor, edge))
}

/// A birth record never opens a cut that is later than the one it states, so what it is said to hold is true of its bytes.
fn a_birth_opens_no_later_cut(stated: u64, cut: u64) -> (out: BirthWord)
    ensures !(out is Silent) ==> cut <= stated,
{
    says(stated, cut)
}

}

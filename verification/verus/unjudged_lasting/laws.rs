// A trouble that lasts is told once, however often the page is read.
use crate::lasting_step::{Named, named_again};
use vstd::prelude::*;

verus! {

/// Two pages at the same moment tell an operator once.
fn a_trouble_is_told_once(before: Option<Named>, now: u64) {
    let (named, told) = named_again(before, now);
    let (_, again) = named_again(Some(named), now);
    assert(told ==> !again);
}

/// A database that is named for the first time is told to nobody.
fn a_moment_is_no_incident(now: u64) {
    let (named, told) = named_again(None, now);
    assert(!told && named.last == now);
}

}

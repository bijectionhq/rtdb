// What the writer enrolls and what the decision asks for.
use crate::premise::{FencePremise, fence_premise, must_enroll};
use vstd::prelude::*;

verus! {

/// Whatever the decision enrolls, the writer enrolled before it. `enrolled` is the tag in the fold. The tag that this open
/// confirmed is the same one or none.
fn a_decision_enrolls_only_what_the_writer_enrolled(issued: u64, enrolled: Option<u64>, active: bool, open: bool, sealed: bool) {
    let confirmed = if active { enrolled } else { None };
    let before = must_enroll(issued, confirmed, open);
    let asked = fence_premise(Some(issued), enrolled, sealed);
    assert(asked == (FencePremise::Register { enrolling: true }) ==> before);
}

/// A write that raises a fence of a ledger which this open confirmed reads no register for its enrollment.
fn a_confirmed_ledger_is_not_enrolled_again(issued: u64) {
    let again = must_enroll(issued, Some(issued), true);
    assert(!again);
}

}

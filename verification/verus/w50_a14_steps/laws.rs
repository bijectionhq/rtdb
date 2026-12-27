//! Consequences of combining the memory fold, page walk and feed rules.

use crate::memory_w50_step::{opens, precedes};
use crate::state_w50_step::unchanged;
use vstd::prelude::*;

verus! {

proof fn generation_change_precedes_rows(shape: bool, visibility: bool, at: u64, schema: u64, row: u64)
    requires schema < row,
    ensures
        !unchanged(shape, visibility, false),
        precedes(Some((at, schema)), Some((at, row))),
        !opens(Some(at), at),
{
}

fn later_expiry_cannot_revive_a_carried_image(
    cut: i64, ordered: Option<i64>, witnessed: Option<i64>, deadline: i64, taken: bool,
) {
    let at = crate::reads_w31_step::expiry_clock(cut, ordered, witnessed);
    let carried = crate::state_w50_step::carry_source(true, taken, true, at < deadline);
    assert(deadline <= cut ==> !carried);
    assert((ordered matches Some(head) && deadline <= head) ==> !carried);
    assert((witnessed matches Some(lower) && deadline <= lower) ==> !carried);
}

fn resolution_requires_fresh_scope(in_scope: bool, conditional: bool) {
    let scope = if in_scope { Ok(()) } else { Err(()) };
    let resolve = crate::submissions_step::resolution_scope(scope, conditional);
    assert((resolve == Ok(true)) == in_scope);
    assert((resolve is Err) == (conditional && !in_scope));
}

}

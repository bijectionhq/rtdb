// What lets a due go.

use vstd::prelude::*;

use crate::pass_step::*;

verus! {

/// ASKED-PASS-1: a due goes only on a pass that ran to its end, owes no job, left no file to rewrite and found no receipt that
/// still ends.
fn a_due_goes_on_a_whole_pass_only(more: bool, next: NextEnd, stopped: bool, once: bool, now: i64, pause: u32) {
    let left = left_when(left_after(more, next), stopped);
    let fired = fires(left, once, now, pause);
    assert(fired is Done <==> !more && next is Never && !stopped);
}

/// ASKED-PASS-2: a due that waits for a receipt does not fire before that receipt ends.
fn a_receipt_is_waited_for(ends: i64, once: bool, now: i64, pause: u32) {
    let left = left_when(left_after(false, NextEnd::Ahead(ends)), false);
    let fired = fires(left, once, now, pause);
    assert(fired matches Fires::Later(at) && at >= ends);
}

}

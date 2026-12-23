//! A parent that ended is forked only where its cut is still held.
use crate::fork_admission::{ForkShape, ParentAnswer, ParentHead, fork_shape, parent_answer};
use vstd::prelude::*;

verus! {

fn an_ended_parent_without_the_cut_is_not_forked() {
    let answer = parent_answer(ParentHead::Ended { moving: false, keeps_cut: false });
    assert(answer is Ended);
}

fn a_continuation_is_never_filtered(own_parent: bool) {
    let request = fork_shape(own_parent, true, true);
    assert(!(request is Admitted));
}

}

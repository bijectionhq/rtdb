//! One Cell has one generation line, and no closure is applied twice.
use crate::fence_step::{CellWriters, FenceStep, closure_follows, fence_step};
use vstd::prelude::*;

verus! {

/// A retry of the loss that retired the Cell finds its fence, and retires nothing again.
fn a_retry_finds_its_fence(expected: u64)
    requires expected < u64::MAX,
{
    let first = fence_step(CellWriters::Serving { generation: expected, admitted: true }, expected);
    assert(first == FenceStep::Retire((expected + 1) as u64));
    let again = fence_step(CellWriters::Retired { generation: expected + 1, same_loss: true }, expected);
    assert(again is Standing);
}

/// A loss that another one overtook takes no fence.
fn another_loss_takes_no_fence(generation: u64, expected: u64) {
    let step = fence_step(CellWriters::Retired { generation, same_loss: false }, expected);
    assert(!(step is Standing) && !(step is Retire));
}

fn a_closure_is_applied_once(position: u64) {
    let again = closure_follows(true, Some(position), position);
    assert(!again);
}

}

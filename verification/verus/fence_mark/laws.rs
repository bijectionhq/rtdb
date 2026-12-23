// What a holder of a fence and a replica of the register rely on.

use crate::mark::*;
use crate::spans::*;
use vstd::prelude::*;

verus! {

/// A raise that changes a fence puts it above where it was, so no claim at the old value stands after it.
pub fn a_raise_passes_the_old_holder(current: Mark, held: Held, at: u64)
{
    let out = raised(Some(current), held, at);
    assert(out is Some ==> height(held) > height(current.held) && held != current.held && out->Some_0 >= current.raised_at);
}

/// No raise moves a sealed fence.
pub fn a_sealed_fence_stays_sealed(raised_at: u64, held: Held, at: u64)
{
    let out = raised(Some(Mark { held: Held::Sealed, raised_at }), held, at);
    assert(out is None);
}

/// A repeated raise changes nothing, so its caller reads the receipt of the first.
pub fn a_retry_keeps_the_receipt(current: Option<Mark>, held: Held, first: u64, again: u64)
{
    if let Some(raised_at) = raised(current, held, first) {
        let out = raised(Some(Mark { held, raised_at }), held, again);
        assert(out is None);
    }
}

/// The order in which registers meet does not matter, and one that comes twice changes nothing.
pub proof fn registers_meet_in_any_order(one: Mark, other: Mark, third: Mark)
    ensures
        join(one, other) == join(other, one),
        join(join(one, other), third) == join(one, join(other, third)),
        join(one, one) == one,
        join(join(one, other), other) == join(one, other),
{
}

/// The join is at least as high as each side, and no higher than both.
pub proof fn a_join_loses_no_raise(one: Mark, other: Mark)
    ensures
        height(join(one, other).held) >= height(one.held), height(join(one, other).held) >= height(other.held),
        join(one, other).held == one.held || join(one, other).held == other.held,
        join(one, other).raised_at >= one.raised_at, join(one, other).raised_at >= other.raised_at,
{
}

/// A seal takes the lineages of its span and keeps every one that was sealed, so no fenced writer comes in again. It seals
/// no other lineage.
pub(crate) fn a_seal_loses_none_and_adds_its_span(stretches: &[Stretch], at: u64, join: bool)
{
    let out = sealed_runs(stretches, at, join);
    assert forall|i: int| 0 <= i < stretches@.len()
        implies seals(out@, i) == ((#[trigger] stretches@[i]).covered || stretches@[i].old is Some) by
    {
        if seals(out@, i) {
            let r = choose|r: int| 0 <= r < out@.len() && covers(#[trigger] out@[r], i);
            assert(after(stretches@[i], at, join) == Some(out@[r].at));
        }
    }
}

/// A seal that is not a join moves no old receipt, so a retry reads the receipt of the first seal.
pub(crate) fn a_seal_moves_no_old_receipt(stretches: &[Stretch], at: u64)
{
    let out = sealed_runs(stretches, at, false);
    assert forall|r: int, i: int| 0 <= r < out@.len() && #[trigger] covers(out@[r], i) && stretches@[i].old is Some
        implies stretches@[i].old == Some(out@[r].at) by {}
}

}

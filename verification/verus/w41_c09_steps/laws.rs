//! Composition laws for speculative charges, retention floors, the ends of logs, lineage claims, changed series, binding
//! writes and the bytes of rows.

use crate::{
    admission_w41_step, ended_w41_step, fork_retention_w41_step, lineage_w41_step, model_w41_step, replay_w41_step, witness_w41_step,
};
use vstd::prelude::*;

verus! {

/// Two charges fit below a ceiling exactly where their sum does, so no split of a charge gets past it.
proof fn two_charges_fit_as_one(charged: u64, first: u64, second: u64, ceiling: Option<u64>)
    requires charged + first + second <= u64::MAX,
    ensures
        admission_w41_step::stays_within(charged, (first + second) as u64, ceiling) <==> (
            admission_w41_step::stays_within(charged, first, ceiling)
            && admission_w41_step::stays_within((charged + first) as u64, second, ceiling)),
{
}

/// A fence never lowers a floor, and gives at least what it asked for.
proof fn a_floor_never_falls(held: u64, asked: u64)
    ensures
        fork_retention_w41_step::floor_after(held, asked) >= held,
        fork_retention_w41_step::floor_after(held, asked) >= asked,
{
}

/// Racing fences leave the same floor, whichever of them wins first.
proof fn the_order_of_fences_does_not_matter(held: u64, one: u64, other: u64)
    ensures
        fork_retention_w41_step::floor_after(fork_retention_w41_step::floor_after(held, one), other)
            == fork_retention_w41_step::floor_after(fork_retention_w41_step::floor_after(held, other), one),
{
}

/// A branch that appears above a fence takes over the floor that the fence wrote.
fn a_raised_floor_is_handed_on(held: u64, asked: u64) -> (out: Option<u64>)
    requires asked > held,
    ensures out == Some(asked),
{
    match fork_retention_w41_step::raised(held, asked) {
        Some(floor) => fork_retention_w41_step::handed_on(floor),
        None => None,
    }
}

/// Neither a split nor a declared loss ever reads as a drop, whatever is left of its annex.
proof fn only_a_closing_seal_without_heirs_drops<M, C, S>(
    memo: Option<(M, ended_w41_step::Memo)>, heirs: ended_w41_step::Heirs<C, S>,
)
    ensures ended_w41_step::told(memo, heirs) == Some(ended_w41_step::End::<M, C, S>::Dropped)
        ==> memo is Some && memo->Some_0.1 is Empty && heirs is Nobody,
{
}

/// Children alone make no split: the closing seal must carry the memo of one.
fn a_split_needs_its_memo(length: usize, splits: bool) -> (out: bool)
    ensures out == (length != 0 && splits),
{
    let heirs: ended_w41_step::Heirs<u64, u64> = ended_w41_step::Heirs::Children(0u64);
    match ended_w41_step::end_of(Some((0u64, ended_w41_step::memo_of(length, splits))), heirs) {
        Some(_) => true,
        None => false,
    }
}

/// Two floors that claim the same end are the same, so a floor at zero does not pass for the birth.
proof fn a_claim_tells_its_floor(one: Option<u64>, other: Option<u64>)
    requires lineage_w41_step::claimed(one) == lineage_w41_step::claimed(other),
    ensures one == other,
{
}

/// No change of a series is told past the head at which it was judged.
fn a_change_is_told_by_the_head(first: Option<u64>, agrees: bool, head: u64) -> (out: Option<u64>)
    requires first matches Some(at) ==> at <= head,
    ensures out matches Some(at) ==> at <= head,
{
    witness_w41_step::series_change(first, agrees, head)
}

/// Of two writes of one binding at most the first stands.
fn a_second_write_never_stands(fits: bool) -> (out: bool)
    ensures !out,
{
    let first = replay_w41_step::stands_once(fits, false);
    replay_w41_step::stands_once(fits, first)
}

/// A row that holds more never weighs less, also where the sum has reached its greatest value.
proof fn more_bytes_never_weigh_less(held: int, more: int)
    requires 0 <= held, 0 <= more,
    ensures model_w41_step::most(held) <= model_w41_step::most(held + more),
{
}

}

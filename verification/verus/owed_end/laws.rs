//! The accepted samples of one start are those that its retained edits left. The edits are the independent fact.

use crate::coord::Version;
use crate::owed_end::{Settled, ends_with, settled};
use crate::slot_end::SlotEnd;
use vstd::prelude::*;

verus! {

/// The sample at `k` alone is unsealed, and it ends at `end`.
spec fn alone(samples: Seq<(Settled, SlotEnd)>, k: int, end: SlotEnd) -> bool {
    &&& 0 <= k < samples.len() && samples[k].1 == end && !(end is Sealed)
    &&& forall|i: int| 0 <= i < samples.len() && i != k ==> (#[trigger] samples[i]).1 is Sealed
}

/// Which end the samples of a start leave open.
spec fn leaves(samples: Seq<(Settled, SlotEnd)>, owed: Option<SlotEnd>) -> bool {
    match owed {
        Some(end) => exists|k: int| #[trigger] alone(samples, k, end),
        None => forall|i: int| 0 <= i < samples.len() ==> (#[trigger] samples[i]).1 is Sealed,
    }
}

/// OWED-END-1: where the settled samples of a start are accepted, at most one of them is unsealed. If an edit of the floor
/// reaches the start, only the sample that this edit put can be the one. `reached` says so, and the edit's sample is last.
fn at_most_one_settled_sample_is_unsealed(samples: &Vec<(Settled, SlotEnd)>, reached: Ghost<bool>) -> (out: Option<Option<SlotEnd>>)
    requires
        forall|i: int| 0 <= i < samples@.len() ==> match (#[trigger] samples@[i]).0 {
            Settled::Older { displaced } => displaced == reached@,
            Settled::AtFloor { written } => i == samples@.len() - 1 && (written ==> reached@),
        },
    ensures
        out matches Some(owed) ==> leaves(samples@, owed),
        out matches Some(Some(end)) ==> reached@ ==> samples@.len() > 0 && samples@.last() == (Settled::AtFloor { written: true }, end),
{
    let mut owed: Option<SlotEnd> = None;
    let mut next = 0;
    while next < samples.len()
        invariant
            next <= samples@.len(),
            forall|i: int| 0 <= i < samples@.len() ==> match (#[trigger] samples@[i]).0 {
                Settled::Older { displaced } => displaced == reached@,
                Settled::AtFloor { written } => i == samples@.len() - 1 && (written ==> reached@),
            },
            leaves(samples@.take(next as int), owed),
            owed is Some && reached@ ==> next == samples@.len() && next > 0
                && samples@.last() == (Settled::AtFloor { written: true }, owed->Some_0),
        decreases samples@.len() - next,
    {
        let (sample, end) = (samples[next].0, samples[next].1);
        let ghost before = samples@.take(next as int);
        let ghost after = samples@.take(next + 1);
        let ghost held = owed;
        match settled(owed, sample, end) {
            Ok(now) => { owed = now; }
            Err(_) => { return None; }
        }
        proof {
            assert(samples@[next as int] == (sample, end));
            assert(after =~= before.push((sample, end)));
            assert forall|i: int| 0 <= i < next implies (#[trigger] after[i]) == before[i] by {}
            if end is Sealed {
                if let Some(open) = held {
                    let k = choose|k: int| #[trigger] alone(before, k, open);
                    assert(alone(after, k, open));
                }
            } else {
                assert(held is None);
                assert(alone(after, next as int, end));
            }
        }
        next += 1;
    }
    proof { assert(samples@.take(next as int) =~= samples@); }
    Some(owed)
}

/// The end of a sample that stood when the edit `next` came: at that edit, or none.
spec fn until(edits: Seq<(Version, Option<SlotEnd>)>, next: int) -> SlotEnd {
    if next < edits.len() { SlotEnd::At(edits[next].0) } else { SlotEnd::Live }
}

/// OWED-END-2: `edits` are the later edits that reach a start, each with the end of the sample it put, if it put one. Where
/// they are accepted, each sample ends at the next edit that reaches the start, and the last one does not end.
fn each_sample_ends_at_the_next_edit(owed: Option<SlotEnd>, edits: &Vec<(Version, Option<SlotEnd>)>) -> (accepted: bool)
    ensures
        accepted ==> (owed matches Some(end) ==> end == until(edits@, 0)),
        accepted ==> forall|i: int| 0 <= i < edits@.len()
            ==> ((#[trigger] edits@[i]).1 matches Some(end) ==> end == until(edits@, i + 1)),
{
    let mut held = owed;
    let mut next = 0;
    while next < edits.len()
        invariant
            next <= edits@.len(),
            held == if next == 0 { owed } else { edits@[next - 1].1 },
            next > 0 ==> (owed matches Some(end) ==> end == until(edits@, 0)),
            forall|i: int| 0 <= i < next - 1 ==> ((#[trigger] edits@[i]).1 matches Some(end) ==> end == until(edits@, i + 1)),
        decreases edits@.len() - next,
    {
        if !ends_with(held, edits[next].0) { return false; }
        held = edits[next].1;
        next += 1;
    }
    match held { Some(end) => end.is_live(), None => true }
}

}

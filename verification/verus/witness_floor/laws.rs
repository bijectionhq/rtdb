// What a run of appends keeps of its keepers' readings (`rtdb_log::signed_time::WitnessedTime`).
use crate::witness_step::{bounds, enclosing, floor, joined, latest, raised};
use vstd::prelude::*;

verus! {

/// Over any run of quorums the lower end is at or above every instant that one of them read as its lower end, whatever
/// order the lagging ones came in, and the span is never inverted.
pub fn no_quorum_takes_an_instant_back(first: (i64, i64), rounds: &[(i64, i64)]) -> (out: (i64, i64))
    requires first.0 <= first.1,
    ensures
        out.0 <= out.1,
        out.0 >= first.0,
        forall|i: int| 0 <= i < rounds@.len() ==> out.0 >= (#[trigger] rounds@[i]).0,
{
    let mut span = joined(None, first);
    let mut at = 0usize;
    while at < rounds.len()
        invariant
            at <= rounds@.len(),
            span.0 <= span.1,
            span.0 >= first.0,
            forall|i: int| 0 <= i < at ==> span.0 >= (#[trigger] rounds@[i]).0,
        decreases rounds@.len() - at,
    {
        span = joined(Some(span), rounds[at]);
        at = at + 1;
    }
    span
}

/// What a round reports after it met a retained floor is true of its own span and of the earlier one together: the floor
/// is at or below the end of the later of them, and the upper end is at or above the start of this one. So neither bound
/// is tighter than the readings show, whatever order the rounds finish in.
pub fn a_met_round_is_no_tighter_than_its_evidence(
    held: Option<i64>, covers: bool, round: (i64, i64), Ghost(earlier): Ghost<int>, Ghost(began): Ghost<int>, Ghost(ended): Ghost<int>,
) -> (out: (i64, i64))
    requires
        covers ==> (held matches Some(prior) ==> prior <= earlier),
        bounds(round, began, ended),
    ensures
        out.0 <= out.1,
        out.0 >= round.0,
        bounds(out, began, if earlier >= ended { earlier } else { ended }),
{
    let (lower, _) = floor(held, covers, round.0);
    (lower, enclosing(lower, round.1))
}

/// The upper end of a round covers its lower end and every one of its readings.
pub fn the_upper_end_covers_every_reading(lower: i64, readings: &[(i64, u64)]) -> (out: i64)
    ensures
        out >= lower,
        forall|i: int| 0 <= i < readings@.len() ==> out >= latest((#[trigger] readings@[i]).0, readings@[i].1),
{
    let mut upper = lower;
    let mut at = 0usize;
    while at < readings.len()
        invariant
            at <= readings@.len(),
            upper >= lower,
            forall|i: int| 0 <= i < at ==> upper >= latest((#[trigger] readings@[i]).0, readings@[i].1),
        decreases readings@.len() - at,
    {
        let (time, behind) = readings[at];
        upper = raised(upper, time, behind);
        at = at + 1;
    }
    upper
}

}

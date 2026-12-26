// What a run of appends keeps of its keepers' readings (`rtdb_log::signed_time::WitnessedTime`).
use crate::witness_step::{
    Taken, Waited, beyond, bounds, enclosing, floor, in_reach, joined, latest, learned, offset_of, raised, reference, shown, taken, vouched,
};
use vstd::prelude::*;

verus! {

/// If the signed lower bound holds, every counted round really ended more than the limit past the wall sample.
pub fn slow_rounds_require_a_real_gap(
    before: i64, after: i64, span: (i64, i64), previous: i64, limit: i64, Ghost(ended): Ghost<int>,
) -> (slow: bool)
    requires 0 <= limit < i64::MAX, span.0 <= ended,
    ensures
        slow ==> after + limit < ended,
        slow <==> after + limit < span.0,
{
    let gap = crate::witness_step::wall_error(before, after, span.0, span.1);
    match crate::witness_step::lag(previous, gap.behind_us, limit) {
        crate::witness_step::Lag::WithinLimit => false,
        crate::witness_step::Lag::First | crate::witness_step::Lag::Continuing => true,
    }
}

/// Any accurate wall bracketing the actual round reports no error, even with loose keeper bounds.
pub fn an_accurate_wall_reports_no_gap(before: i64, after: i64, span: (i64, i64), began: i64, ended: i64)
    -> (out: crate::witness_step::WallError)
    requires before <= began, ended <= after, bounds(span, began as int, ended as int),
    ensures out.behind_us == 0, out.ahead_us == 0,
{
    crate::witness_step::wall_error(before, after, span.0, span.1)
}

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

/// A time that a writer takes from the keepers lies no more than the limit past the true time or past this host's wall clock,
/// so a far one needs wrong keepers and a wrong wall together. `drift` is what the longest wait may add to the true time.
/// And a wall that is set right again takes every true time, whatever the last round and the wait since then say. So a pause
/// that this host counted nowhere locks no writer out.
pub fn no_time_is_taken_far_past_the_true_one(
    told: Option<i64>, last: Option<(i64, Waited)>, wall: i64, most: u64, Ghost(truth): Ghost<int>, Ghost(drift): Ghost<int>,
) -> (out: Option<i64>)
    requires last matches Some((at, waited)) ==> at + waited.most <= truth + drift,
    ensures
        out matches Some(at) ==> told == Some(at) && (at <= truth + drift + most || at <= wall + most),
        told matches Some(at) ==> at <= wall + most ==> out == Some(at),
{
    match taken(told, reference(last, wall), most) {
        Taken::Time => told,
        Taken::Unknown => None,
        Taken::Beyond { .. } => None,
    }
}

/// A time that this host's own clock proposes lies no more than the limit past the true time, also where the clock that
/// counts the wait runs as fast as its rate allows, and a round of more than `old` ago vouches for none.
pub fn no_host_proposes_a_far_time(
    at: i64, known: i64, waited: Waited, most: u64, old: u64, Ghost(truth): Ghost<int>,
) -> (out: bool)
    requires known + waited.least <= truth,
    ensures
        out ==> at <= truth + most && waited.most <= old,
        waited.most <= old && at <= known + waited.least + most ==> out,
{
    in_reach(at, known, waited, most, old)
}

/// No turn is ended more than the limit before its lapse, however far ahead this host's wall clock is, and none stands past
/// the instant that has passed for certain, however far behind it is.
pub fn no_wrong_wall_ends_a_live_turn(
    wall: i64, known: i64, waited: Waited, most: u64, lapse: i64, Ghost(truth): Ghost<int>,
) -> (ended: bool)
    requires known + waited.least <= truth,
    ensures
        ended ==> lapse <= truth + most,
        lapse <= known + waited.least ==> ended,
{
    vouched(wall, known, waited, most) >= lapse
}

/// One wrong keeper opens no far ceiling. The least reading of a quorum and the wall that a quorum passed are both at or
/// below what some right clock read, `right`, so the offset is no more than the right clock's own, or the usual one.
pub fn one_keeper_moves_no_offset_far(
    local: i64, lo: i64, hi: i64, wall: i64, usual: u64, margin: u64, most: u64, Ghost(right): Ghost<int>,
) -> (out: (Option<i64>, Option<i64>))
    requires lo <= right, wall <= right, usual <= most, most <= i64::MAX, margin <= i64::MAX - most,
    ensures
        out.0 matches Some(offset) ==> 0 <= offset <= most
            && (offset <= usual || offset <= beyond(right, local as int)),
        out.1 matches Some(offset) ==> 0 <= offset <= most + margin
            && offset <= beyond(right, local as int) + margin,
{
    (shown(local, lo, hi, usual, most), learned(local, wall, margin, most))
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

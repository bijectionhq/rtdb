use crate::production::{TimeRefusal, TimeReq, assign, after, step_past, advances, automatic_time};
use crate::{coord::Version, cursor, sequencer::{self, Fault}, version_line};
use crate::time_window::{TimeWindow, WindowFit};
use crate::timestamp::Timestamp;
use crate::transact::GrantedTime;
use vstd::prelude::*;

verus! {

pub fn no_assignment_uses_the_open_endpoint() {
    let automatic = assign(None, None, TimeReq::Observed(i64::MAX));
    let hinted = assign(None, None, TimeReq::Hint { hint: i64::MAX, observed: 0 });
    assert(automatic == Err(TimeRefusal::Exhausted));
    assert(hinted == Err(TimeRefusal::Exhausted));
}

// RETIRED with e8fb8ba837 (E:243, explicit client time removed by design): LAW TIME-EXPLICIT-LEAD
// (`explicit_time_has_an_inclusive_lead_bound`: an explicit time is admitted up to `observed + lead` inclusive, refused
// `LeadsTooFar` beyond it and `NotAfterPredecessor` at a tie) and its controls `accept_an_explicit_time_beyond_lead` and
// `admit_an_explicit_tie`. `TimeReq::Explicit` no longer exists, so no request names a time to bound or refuse. The
// predecessor law survives on the Observed and Hint arms: `assign` steps one tick past the predecessor
// (`automatic_time`), bound by `a_tied_time_does_not_advance`, `a_stalled_clock_advances_one_tick` and
// `a_witnessed_time_is_the_least_time_at_the_witness_and_after_the_predecessor`, with the re-pointed control
// `lose_the_predecessor_time`.

pub fn hints_clamp_before_stepping_past_the_predecessor() {
    let clamped = assign(Some(10), Some(90), TimeReq::Hint { hint: 300, observed: 100 });
    let stepped = assign(Some(10), Some(110), TimeReq::Hint { hint: 300, observed: 100 });
    assert(clamped == Ok(110));
    assert(stepped == Ok(111));
}

// LAW TIME-SYSTEM-STRICT. A read basis names a transaction by its system time, so a tie never advances.
pub fn a_tied_time_does_not_advance(previous: i64) {
    let tied = advances(Some(previous), previous);
    assert(!tied);
}

// LAW TIME-SYSTEM-FIRST.
pub fn first_uses_the_clock(candidate: i64) {
    let assigned = automatic_time(None, candidate);
    assert(assigned == Some(candidate));
}

// LAW TIME-SYSTEM-CLOCK.
pub fn an_advancing_clock_is_used_unchanged(previous: i64, candidate: i64)
    requires previous < candidate,
{
    let assigned = automatic_time(Some(previous), candidate);
    assert(assigned == Some(candidate));
}

// LAW TIME-SYSTEM-MONOTONIC.
pub fn every_automatic_assignment_advances(previous: i64, candidate: i64) {
    let assigned = automatic_time(Some(previous), candidate);
    if let Some(time) = assigned {
        assert(previous < time);
    }
}

// LAW TIME-SYSTEM-MINIMAL.
pub fn a_stalled_clock_advances_one_tick(previous: i64, candidate: i64)
    requires candidate <= previous, previous < i64::MAX,
{
    let assigned = automatic_time(Some(previous), candidate);
    assert(assigned.is_some() && assigned.unwrap() as int == previous as int + 1);
}

// LAW TIME-SYSTEM-EXHAUSTION.
pub fn the_maximum_cannot_be_advanced(candidate: i64) {
    let assigned = automatic_time(Some(i64::MAX), candidate);
    assert(assigned.is_none());
}

// LAW TIME-SUPPLIED-STRICT. A supplied time that does not follow its predecessor's is refused.
pub fn a_supplied_time_must_follow_its_predecessor(previous: i64, candidate: i64)
    requires candidate <= previous,
{
    let admitted = advances(Some(previous), candidate);
    assert(!admitted);
}

// LAW TIME-SUPPLIED-FUTURE. As in XTDB, a supplied time that follows its predecessor is admitted however far it
// leads now, and the automatic time after it steps one tick past it.
pub fn a_supplied_time_may_lead_now(previous: i64, candidate: i64, now: i64)
    requires previous < candidate, now < candidate, candidate < i64::MAX,
{
    let admitted = advances(Some(previous), candidate);
    let following = automatic_time(Some(candidate), now);
    assert(admitted && following == Some((candidate + 1) as i64));
}

pub fn an_advancing_hint_without_a_lead_limit_is_used_unchanged(previous: i64, hint: i64, observed: i64)
    requires previous < hint < i64::MAX,
{
    let assigned = assign(None, Some(previous), TimeReq::Hint { hint, observed });
    assert(assigned == Ok(hint));
}

// LAW TIME-WITNESSED (Pass E-assign, §3.2, X1). The writer's witnessed grant (`grant_witnessed`, then
// `rtdb_tx::time_window::erase_stamp` for an erase) gives every seated row or catalog write, a timed one included,
// this assignment with the keepers' witnessed upper bound as its observation and the pipeline's speculative
// predecessor: the least addressable time at least the witnessed upper bound and strictly after the predecessor, and a
// refusal only when no addressable time is both.
pub fn a_witnessed_time_is_the_least_time_at_the_witness_and_after_the_predecessor(previous: Option<i64>, upper: i64) {
    let assigned = assign(None, previous, TimeReq::Observed(upper));
    match assigned {
        Ok(time) => {
            assert(upper <= time);
            assert(after(previous, time));
            assert(time < i64::MAX);
            assert(time as int == step_past(previous, upper as int));
        }
        Err(refusal) => {
            assert(refusal == TimeRefusal::Exhausted);
            assert(step_past(previous, upper as int) >= i64::MAX as int);
        }
    }
}

// A witness at or behind the speculative predecessor steps one past it instead of waiting; one ahead is used as is.
pub fn a_witness_behind_the_speculative_predecessor_steps_one_past_it() {
    let behind = assign(None, Some(500), TimeReq::Observed(100));
    let tied = assign(None, Some(500), TimeReq::Observed(500));
    let ahead = assign(None, Some(100), TimeReq::Observed(500));
    let first = assign(None, None, TimeReq::Observed(500));
    assert(behind == Ok(501));
    assert(tied == Ok(501));
    assert(ahead == Ok(500));
    assert(first == Ok(500));
}

// LAW TIME-WITNESSED-NOT-BEFORE (Pass E-window, §3.2, X1f). `decide_request` admits a write with `not_before` only once
// the keepers' witnessed lower bound reaches it, and the grant assigns this time over the same witness's upper bound, so
// a committed write is never before `not_before`: `t >= hi >= lo >= not_before`.
pub fn a_write_admitted_at_its_window_is_never_before_not_before(
    previous: Option<Timestamp>, lower: i64, upper: i64, not_before: i64, before: Option<Timestamp>,
)
    requires not_before <= lower, lower <= upper,
{
    let time = GrantedTime { predecessor: previous, request: TimeReq::Observed(upper), lead: None };
    let window = TimeWindow { not_before: Some(Timestamp(not_before)), before };
    let ghost predecessor = match previous { Some(t) => Some(t.0), None => None };
    match time.assigned() {
        Ok(at) => {
            assert(at.0 as int == step_past(predecessor, upper as int));
            assert(upper <= at.0);
            assert(not_before <= at.0);
            let fit = window.fit(at);
            assert(fit != WindowFit::Early);
            assert((fit == WindowFit::Inside) == !(before matches Some(end) && end.0 <= at.0));
        }
        Err(fault) => {
            assert(fault == TimeRefusal::Exhausted);
            assert(step_past(predecessor, upper as int) >= i64::MAX as int);
        }
    }
}

// A single mapping suffices for the complete batch, including negative
// offsets. A terminal physical or logical slot can be the last grant.
pub fn mapped_batch(last: u64, next: u64, offset: i64, previous: Option<Timestamp>,
    floor: Timestamp, count: usize, i: usize,
) {
    let Some(v) = version_line::version(next, offset) else { return };
    let seq = sequencer::home(Version(last));
    let out = seq.batch(next, Version(v), previous, floor, count);
    assert((out == Err(Fault::Order)) == (count > 0 && v <= last));
    assert((out is Ok) == (count == 0 || (v > last && next + count <= u64::MAX + 1
        && next + offset + count <= u64::MAX + 1)));
    let Ok(items) = out else { return };
    assert(items@.len() == count);
    if i < count {
        let p = next + i as u64;
        let at = version_line::version(p, offset);
        let grant = items[i];
        assert(at == Some(grant.version.0));
        let position = version_line::position(grant.version.0, offset);
        assert(position == Some(p));
        assert(grant.fit == WindowFit::Inside);
        let ghost first = match previous {
            Some(t) if floor.0 <= t.0 => t.0 + 1,
            _ => floor.0 as int,
        };
        match grant.time.assigned() {
            Ok(t) => {
                assert(t.0 as int == first + i);
                assert(t.0 < i64::MAX);
            }
            Err(fault) => {
                assert(fault == TimeRefusal::Exhausted);
                assert(i64::MAX <= first + i);
            }
        }
        let single = seq.grant(grant.version, grant.time.predecessor, floor, TimeWindow::OPEN);
        assert(single == Ok(grant));
    }
}

// Start at the physical head and any previous decided frontier. The
// nonnegative Home stream is the one reconstructed by the recovered cut.
pub fn resumed_batch(head: u64, through: u64, offset: i64, previous: Option<Timestamp>,
    floor: Timestamp, count: usize, i: usize,
)
    requires offset >= 0, count > 0,
{
    let ghost end = if head + offset >= through { head + offset } else { through as int };
    let Some(current) = version_line::version(head, offset) else {
        assert(end + count > u64::MAX);
        return;
    };
    let Some((last, next)) = cursor::after(head, current, through) else {
        assert(end + count > u64::MAX);
        return;
    };
    let Some(v) = version_line::version(next, offset) else {
        assert(end + count > u64::MAX);
        return;
    };
    let mut seq = sequencer::home(Version(current));
    seq.resume(Version(last));
    let out = seq.batch(next, Version(v), previous, floor, count);
    assert((out is Ok) == (end + count <= u64::MAX));
    assert(out != Err(Fault::Order));
    let Ok(items) = out else { return };
    assert(items@.len() == count);
    assert(seq.taken().0 == end);
    if i < count {
        let grant = items[i];
        assert(grant.version.0 == end + 1 + i);
        let position = version_line::position(grant.version.0, offset);
        assert(position == Some((next + i) as u64));
        seq.took(grant.version);
        let last = seq.last();
        assert(last == grant.version);
        let replay = seq.grant(grant.version, previous, floor, TimeWindow::OPEN);
        assert(replay == Err(Fault::Order));
    }
}

// GroupClock tries an append bound only for a grant with an upper
// window and no lower one. A clock refusal never counts as a fit.
pub fn before_bound(last: u64, first: u64, previous: Option<Timestamp>, floor: Timestamp, end: Timestamp) {
    let window = TimeWindow { not_before: None, before: Some(end) };
    let seq = sequencer::home(Version(last));
    let out = seq.grant(Version(first), previous, floor, window);
    assert((out is Ok) == (last < first));
    let Ok(grant) = out else { return };
    let assigned = grant.time.assigned();
    assert((assigned is Ok && grant.fit == WindowFit::Inside)
        == (assigned matches Ok(at) && at.0 < end.0));
}

}

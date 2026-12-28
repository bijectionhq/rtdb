//! A writer that can't finish its recovery is told of for as long as that lasts.

use crate::{error::{Kind, UnavailableKind}, lasting::*};
use vstd::prelude::*;

verus! {

/// A refusal that no attempt changes is known to an operator from its first attempt on, whatever was held before.
fn a_refusal_for_good_is_told_at_once(held: Option<Failing>, epoch: u64, at: u64)
{
    let ended = after(held, Attempt::Unfinished { epoch, passes: false }, at);
    assert(is_due(failing_since(held, epoch, at), false, at));
    if ended.tell { assert(is_known(Some(at), at)); }
    assert(ended.failing matches Some(failing) && is_known(failing.told, at));
}

/// A writer that failed at `first` and still fails a bound later is known, whatever its refusals were and however often it
/// tried or recovered between, as long as it never worked for a while. So it is either finished by a later pass for good or
/// told as an incident.
fn a_lasting_recovery_is_told(held: Failing, first: u64, at: u64, passes: bool)
    requires
        held.since <= first,
        first <= at,
        at - first >= PASSES_WITHIN,
        !settles(held.serves, at),
{
    let ended = after(Some(held), Attempt::Unfinished { epoch: held.epoch, passes }, at);
    assert(is_due(failing_since(Some(held), held.epoch, at), passes, at));
    if ended.tell { assert(is_known(Some(at), at)); }
    assert(ended.failing matches Some(failing) && is_known(failing.told, at));
}

/// An attempt that fails never moves the time since which the writer fails, and never forgets that it was told.
fn a_failed_attempt_restarts_nothing(held: Failing, at: u64, passes: bool)
    requires
        !settles(held.serves, at),
{
    let ended = after(Some(held), Attempt::Unfinished { epoch: held.epoch, passes }, at);
    assert(ended.failing matches Some(failing) && failing.since == held.since && failing.epoch == held.epoch);
    assert(!ended.tell ==> (ended.failing matches Some(failing) && failing.told == held.told));
}

/// A writer that hangs while it recovers is told when the timer beside it asks next, though it says nothing: at that time the recovery has
/// lasted for the bound, and was not told of for as long. That time is one bound after the recovery began, or after the last
/// time that it was told.
fn a_writer_that_hangs_is_told(held: Failing)
    requires
        held.serves is None,
{
    let next = judged_next(held);
    if next < u64::MAX {
        let ended = after(Some(held), Attempt::Unfinished { epoch: held.epoch, passes: true }, next);
        assert(ended.tell);
    }
    assert(held.told is None ==> next <= held.since + PASSES_WITHIN);
}

/// A writer that recovers and fails again before it has worked for a while goes on failing since the same time.
fn a_recovery_that_does_not_hold_ends_nothing(held: Failing, recovered: u64, at: u64)
    requires
        held.serves is None,
        recovered <= at,
        at - recovered < SETTLES_AFTER,
{
    let between = after(Some(held), Attempt::Serves, recovered);
    let ended = after(between.failing, Attempt::Unfinished { epoch: held.epoch, passes: true }, at);
    assert(ended.failing matches Some(failing) && failing.since == held.since);
}

/// A record that is damaged, malformed or not supported does not pass by itself.
fn damage_does_not_pass(kind: &Kind, detail: Option<crate::public::Detail>)
{
    let waits = passes(kind, detail, false);
    assert(*kind is Fault || *kind is Incorrect || *kind is Unsupported || *kind is Forbidden ==> !waits);
}

/// A log that another replication policy wrote is told to an operator from the first attempt on, whatever was held before.
fn another_policy_is_told_at_once(held: Option<Failing>, epoch: u64, at: u64)
{
    let waits = passes(&Kind::Unavailable(UnavailableKind::ReplicationDiffers), None, false);
    let ended = after(held, Attempt::Unfinished { epoch, passes: waits }, at);
    assert(is_due(failing_since(held, epoch, at), waits, at));
    if ended.tell { assert(is_known(Some(at), at)); }
    assert(ended.failing matches Some(failing) && is_known(failing.told, at));
}

/// Once an operator was told that a writer cannot recover, no write is told that this node has no writer. A refusal of
/// another kind keeps its own reason.
fn a_stopped_writer_sends_no_write_elsewhere(refused: &Kind)
{
    let explained = hears_why(true, refused);
    assert((*refused matches Kind::Route(route) && route is NoWriter) ==> explained);
    assert(!(*refused is Route) ==> !explained);
}

/// A refusal is over once its work is done, whoever did it, so no later write hears an old reason and the next refusal gets a time
/// of its own.
fn a_refusal_ends_with_its_work(act: SpaceAct, left: Left)
{
    let held = stands(act, left);
    assert(act is Drop && !left.sealed ==> !held);
    assert(act is Publish && !left.cut ==> !held);
    assert(act is Cut && !left.cut && !left.live && !left.sealed ==> !held);
}

/// The refusal of the last step of a cut, the drop of the rolled segments, stays while such a segment is there, also in a database
/// that nobody writes to.
fn an_undropped_segment_keeps_its_cut_refused(left: Left)
    requires
        left.same_root,
        left.sealed,
{
    let held = stands(SpaceAct::Cut, left);
    assert(held);
}

/// As long as nothing changed and there is work left, a refusal stays, so one that lasts is told.
fn a_refusal_stays_with_its_work(act: SpaceAct, left: Left)
    requires
        left.sealed,
        left.cut,
        left.same_segment,
        left.same_root,
        left.unanswered,
{
    let held = stands(act, left);
    assert(held);
}

/// Once an operator was told that a log gives no space back, no write hears that a full log is only busy, and a refusal is
/// never explained by the one and the other.
fn a_full_log_that_stays_full_says_so(refused: &Kind, detail: Option<crate::public::Detail>)
{
    let explained = hears_of_space(true, refused, detail);
    let stopped = hears_why(true, refused);
    assert((*refused matches Kind::Busy(busy) && busy is Busy && detail == Some(crate::public::FLUSH_PRESSURE)) ==> explained);
    assert(!(explained && stopped));
}

}

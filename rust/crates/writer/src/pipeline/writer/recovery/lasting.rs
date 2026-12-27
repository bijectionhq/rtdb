//! When a recovery that does not finish is told to an operator.
//!
//! A writer that can't finish its recovery keeps its seat and takes no write, so nothing but this tells of it. A refusal that
//! no later attempt changes is told at once, and one that may pass once it has lasted. A writer that hangs is told as one
//! that may pass. All are told again while they last. A recovery alone ends nothing: a writer that fails again soon after it goes
//! on failing, until it has worked for a while.
//! `verification/verus/recovery_lasting` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::error::public;
use rtdb_value::error::{BusyKind, ConflictKind, Kind, NotFoundKind, RouteRefusal, UnavailableKind};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long refusals that may pass go on before they are told, in nanoseconds. A recovery takes seconds, and the writer
/// tries again at least every two.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) const PASSES_WITHIN: u64 = 60_000_000_000;

/// How long a recovery that goes on failing stays untold after it was told, in nanoseconds.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) const TOLD_AGAIN_AFTER: u64 = 60_000_000_000;

/// How long a writer works after a recovery until its next failure counts as a new one, in nanoseconds.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) const SETTLES_AFTER: u64 = 60_000_000_000;

/// The recovery of the writer at `epoch`, which has failed since `since`. All times are of one clock.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Failing {
    pub(super) epoch: u64,
    pub(super) since: u64,
    /// When an operator was told last.
    pub(super) told: Option<u64>,
    /// Since when it works again, after its last recovery.
    pub(super) serves: Option<u64>,
}

/// What is known of an attempt to recover.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Attempt {
    /// The writer gave its seat up. The next open is told of by its own incident.
    Over,
    /// The writer serves again.
    Serves,
    /// The writer at `epoch` still recovers: its attempt was refused, or has not ended yet. `passes` says that it may still
    /// succeed by itself.
    Unfinished { epoch: u64, passes: bool },
}

/// An act that frees space in the log. The refusals of one say nothing of another.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SpaceAct {
    /// A flush cut, from its first record to its drop.
    Cut,
    /// The publication of a root over a raised floor.
    Publish,
    Roll,
    Drop,
    /// The question to the keepers for their space.
    Probe,
}

/// What the log still has for these acts to do, and what stands as it did when one of them was refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Left {
    /// The log keeps a rolled segment.
    pub(super) sealed: bool,
    /// A cut was recorded and no root has published it.
    pub(super) cut: bool,
    /// Rows are in no root yet.
    pub(super) live: bool,
    /// The writer still appends to the same segment.
    pub(super) same_segment: bool,
    /// The newest root is the same.
    pub(super) same_root: bool,
    /// The keepers have answered no append since.
    pub(super) unanswered: bool,
}

/// What the writer keeps after an attempt, and whether an operator is told now.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct After {
    pub(super) failing: Option<Failing>,
    pub(super) tell: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Something else moves, is busy or does not answer, and a later attempt may find it changed. A log that another replication
/// policy wrote stays as it is, though another node may read it.
pub(super) open spec fn may_change(kind: Kind, detail: Option<public::Detail>) -> bool {
    ||| kind is Busy
    ||| kind matches Kind::Unavailable(absent) && !(absent is ReplicationDiffers)
    ||| kind is Interrupted
    ||| kind is Route
    ||| kind matches Kind::NotFound(absent) && absent is NotFound && detail == Some(public::NO_HEAD)
    ||| kind matches Kind::Conflict(conflict) && (conflict is Fenced || (conflict is Conflict && (
        detail == Some(public::HEAD_MOVED) || detail == Some(public::WRITER_EPOCH_STALE) || detail == Some(public::STANDING_STATE)
        || detail == Some(public::SUSPENDED) || detail == Some(public::QUARANTINED))))
}

/// The writer has worked for a while since its last recovery.
pub(super) open spec fn settles(serves: Option<u64>, at: u64) -> bool {
    serves matches Some(from) && from <= at && at - from >= SETTLES_AFTER
}

/// A failure at `at` belongs to what was held.
pub(super) open spec fn goes_on(held: Option<Failing>, epoch: u64, at: u64) -> bool {
    held is Some && held->Some_0.epoch == epoch && !settles(held->Some_0.serves, at)
}

/// Since when the writer at `epoch` has failed to recover, if it fails at `at`.
pub(super) open spec fn failing_since(held: Option<Failing>, epoch: u64, at: u64) -> u64 {
    if goes_on(held, epoch, at) { held->Some_0.since } else { at }
}

/// When an operator was last told of the writer at `epoch`.
pub(super) open spec fn last_told(held: Option<Failing>, epoch: u64, at: u64) -> Option<u64> {
    if goes_on(held, epoch, at) { held->Some_0.told } else { None }
}

/// The refusal says that this node has no writer, so its caller looks for one elsewhere.
pub(super) open spec fn sends_elsewhere(kind: Kind) -> bool {
    kind matches Kind::Route(route) && (route is NoWriter || route is NotSeat)
}

pub(super) open spec fn is_due(since: u64, passes: bool, at: u64) -> bool { !passes || at - since >= PASSES_WITHIN }

/// An operator was told, and not long ago.
pub(super) open spec fn is_known(told: Option<u64>, at: u64) -> bool { told matches Some(told) && told <= at && at - told < TOLD_AGAIN_AFTER }

}

/// Whether a later attempt may succeed although nobody acts. `moved` says that the refusal names a head or a segment that
/// another step has replaced since.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (moved || may_change(*kind, detail))))]
pub(super) fn passes(kind: &Kind, detail: Option<public::Detail>, moved: bool) -> bool {
    if moved { return true; }
    match kind {
        Kind::Unavailable(UnavailableKind::ReplicationDiffers) => false,
        Kind::Busy(_) | Kind::Unavailable(_) | Kind::Interrupted(_) | Kind::Route(_) | Kind::Conflict(ConflictKind::Fenced) => true,
        Kind::NotFound(NotFoundKind::NotFound) => matches!(detail, Some(public::NO_HEAD)),
        Kind::Conflict(ConflictKind::Conflict) => matches!(detail, Some(public::HEAD_MOVED | public::WRITER_EPOCH_STALE
            | public::STANDING_STATE | public::SUSPENDED | public::QUARANTINED)),
        _ => false,
    }
}

/// Whether the caller of a refused write hears why the writer stopped, instead of a refusal that sends it to another node. The
/// writer is here and tries to recover. `stopped` says that an operator was told of that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (stopped && sends_elsewhere(*refused))))]
pub(super) fn hears_why(stopped: bool, refused: &Kind) -> bool {
    stopped && matches!(refused, Kind::Route(RouteRefusal::NoWriter | RouteRefusal::NotSeat))
}

/// Whether the refusal of `act` still says something of the log. Other paths of the writer do the same work, and once it is done
/// the refusal is over, whoever did it. A cut ends with the drop of the rolled segments, so one that is still there is its work.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    act is Cut ==> out == (left.same_root && (left.cut || left.live || left.sealed)),
    act is Publish ==> out == left.cut,
    act is Roll ==> out == left.same_segment,
    act is Drop ==> out == left.sealed,
    act is Probe ==> out == left.unanswered,
))]
pub(super) fn stands(act: SpaceAct, left: Left) -> bool {
    match act {
        SpaceAct::Cut => left.same_root && (left.cut || left.live || left.sealed),
        SpaceAct::Publish => left.cut,
        SpaceAct::Roll => left.same_segment,
        SpaceAct::Drop => left.sealed,
        SpaceAct::Probe => left.unanswered,
    }
}

/// Whether the caller of a write that a full log refused hears why the log stays full. `stuck` says that an operator was told
/// of that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (stuck && (*refused matches Kind::Busy(busy) && busy is Busy && detail == Some(public::FLUSH_PRESSURE))),
))]
pub(super) fn hears_of_space(stuck: bool, refused: &Kind, detail: Option<public::Detail>) -> bool {
    stuck && matches!(refused, Kind::Busy(BusyKind::Busy)) && matches!(detail, Some(public::FLUSH_PRESSURE))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settles(serves, at)))]
fn has_settled(serves: Option<u64>, at: u64) -> bool {
    match serves {
        Some(from) => from <= at && at - from >= SETTLES_AFTER,
        None => false,
    }
}

/// What follows from an attempt that stands so at `at`, after `held`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    attempt is Over ==> out.failing is None && !out.tell,
    attempt is Serves ==> !out.tell && match held {
        None => out.failing is None,
        Some(failing) => out.failing == Some(Failing {
            epoch: failing.epoch, since: failing.since, told: failing.told,
            serves: if failing.serves is Some { failing.serves } else { Some(at) },
        }),
    },
    attempt matches Attempt::Unfinished { epoch, passes } ==> {
        &&& out.tell == (is_due(failing_since(held, epoch, at), passes, at) && !is_known(last_told(held, epoch, at), at))
        &&& out.failing == Some(Failing {
                epoch, since: failing_since(held, epoch, at), told: if out.tell { Some(at) } else { last_told(held, epoch, at) },
                serves: None,
            })
    },
))]
pub(super) fn after(held: Option<Failing>, attempt: Attempt, at: u64) -> After {
    let (epoch, passes) = match attempt {
        Attempt::Over => return After { failing: None, tell: false },
        Attempt::Serves => {
            let Some(failing) = held else { return After { failing: None, tell: false } };
            let serves = if failing.serves.is_some() { failing.serves } else { Some(at) };
            return After { failing: Some(Failing { epoch: failing.epoch, since: failing.since, told: failing.told, serves }), tell: false };
        }
        Attempt::Unfinished { epoch, passes } => (epoch, passes),
    };
    let mut failing = match held {
        Some(failing) => if failing.epoch == epoch && !has_settled(failing.serves, at) {
            Failing { epoch, since: failing.since, told: failing.told, serves: None }
        } else {
            Failing { epoch, since: at, told: None, serves: None }
        },
        None => Failing { epoch, since: at, told: None, serves: None },
    };
    let known = match failing.told {
        Some(told) => told <= at && at - told < TOLD_AGAIN_AFTER,
        None => false,
    };
    let due = !passes || (failing.since <= at && at - failing.since >= PASSES_WITHIN);
    let tell = due && !known;
    if tell { failing.told = Some(at); }
    After { failing: Some(failing), tell }
}

/// When a recovery that still runs has to be judged next. A writer that hangs says nothing, so a timer beside it asks then.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out < u64::MAX ==> out >= failing.since + PASSES_WITHIN && (failing.told matches Some(told) ==> out >= told + TOLD_AGAIN_AFTER),
    out <= failing.since + PASSES_WITHIN || (failing.told matches Some(told) && out <= told + TOLD_AGAIN_AFTER),
))]
pub(super) fn judged_next(failing: Failing) -> u64 {
    let lasts = if failing.since <= u64::MAX - PASSES_WITHIN { failing.since + PASSES_WITHIN } else { u64::MAX };
    let Some(told) = failing.told else { return lasts };
    let again = if told <= u64::MAX - TOLD_AGAIN_AFTER { told + TOLD_AGAIN_AFTER } else { u64::MAX };
    if lasts <= again { again } else { lasts }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::FaultKind;

    #[test]
    fn a_recovery_that_lasts_is_told_and_told_again() {
        let refused = |passes| Attempt::Unfinished { epoch: 4, passes };
        let first = after(None, refused(false), 10);
        assert!(first.tell, "no attempt changes that refusal");
        assert!(!after(first.failing, refused(false), 10 + TOLD_AGAIN_AFTER - 1).tell);
        assert!(after(first.failing, refused(false), 10 + TOLD_AGAIN_AFTER).tell);

        let first = after(None, refused(true), 10);
        assert!(!first.tell);
        assert!(!after(first.failing, refused(true), 10 + PASSES_WITHIN - 1).tell);
        assert_eq!(judged_next(first.failing.unwrap()), 10 + PASSES_WITHIN);
        let lasted = after(first.failing, refused(true), 10 + PASSES_WITHIN);
        assert!(lasted.tell);
        assert_eq!(judged_next(lasted.failing.unwrap()), 10 + PASSES_WITHIN + TOLD_AGAIN_AFTER);
        assert_eq!(after(lasted.failing, Attempt::Over, 20 + PASSES_WITHIN), After { failing: None, tell: false });
        assert!(!after(lasted.failing, Attempt::Unfinished { epoch: 5, passes: true }, 20 + PASSES_WITHIN).tell, "another writer");
    }

    #[test]
    fn only_a_writer_that_has_worked_for_a_while_starts_anew() {
        let failed = Attempt::Unfinished { epoch: 4, passes: true };
        let mut held = after(None, failed, 0).failing;
        for turn in 1..=2 {
            let at = turn * SETTLES_AFTER / 2;
            held = after(held, Attempt::Serves, at - 1).failing;
            let again = after(held, failed, at);
            assert_eq!((again.failing.unwrap().since, again.tell), (0, at >= PASSES_WITHIN), "it fails again soon after each recovery");
            held = again.failing;
        }
        let serves = after(held, Attempt::Serves, 2 * SETTLES_AFTER).failing;
        assert_eq!(after(serves, Attempt::Serves, 3 * SETTLES_AFTER - 1).failing, serves, "a repeat does not move the time");
        let anew = after(serves, failed, 3 * SETTLES_AFTER);
        assert_eq!((anew.failing.unwrap().since, anew.tell), (3 * SETTLES_AFTER, false));
    }

    #[test]
    fn a_cut_stays_refused_until_its_rolled_segment_is_dropped() {
        let left = |sealed, same_root| Left { sealed, cut: false, live: false, same_segment: true, same_root, unanswered: false };
        assert!(stands(SpaceAct::Cut, left(true, true)), "nobody writes, and the segment is still there");
        assert!(!stands(SpaceAct::Cut, left(false, true)));
        assert!(!stands(SpaceAct::Cut, left(true, false)));
    }

    #[test]
    fn damaged_evidence_does_not_pass() {
        assert!(!passes(&Kind::Fault(FaultKind::Internal), None, false));
        assert!(passes(&Kind::Fault(FaultKind::Internal), None, true));
        assert!(passes(&public::LOG_UNAVAILABLE.code().kind, Some(public::LOG_UNAVAILABLE), false));
        assert!(!passes(&Kind::Unavailable(UnavailableKind::ReplicationDiffers), None, false), "no restart changes the policy of a node");
    }
}

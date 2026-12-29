//! What a simulation did, in order.
#![allow(unexpected_cfgs)]

use rtdb_embedded::Lifetime;

use crate::{Duration, faults::FaultProfile};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: sim_values = RTDB.Serve.SimValues.reachable
pub open spec fn can_reach(cut: bool, running: bool) -> bool {
    !cut && running
}

// lean-link: sim_values = RTDB.Serve.SimValues.endMismatch
pub open spec fn end_mismatch(common: usize, left: usize, right: usize) -> Option<usize> {
    if common < left || common < right { Some(common) } else { None }
}

// lean-link: sim_values = RTDB.Serve.SimValues.stillRunning
pub open spec fn survives_work(running: bool, lost_power: bool) -> bool {
    running && !lost_power
}

// lean-link: sim_values = RTDB.Serve.SimValues.liveAfterOpen
pub open spec fn live_after_open(running: bool, succeeded: bool) -> bool {
    running || succeeded
}

// lean-link: sim_values = RTDB.Serve.SimValues.maintenanceCompleted
pub open spec fn maintenance_completed(storage_ok: bool, held_back: bool) -> bool {
    storage_ok && !held_back
}
}

/// What a handle asked for.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub enum Call { Submit, Read, Changes, Pin, Unpin, RetainedFloor, RaiseFloor, WitnessedTime }

/// How a call ended for its caller.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub enum CallEnd {
    /// The link was cut or the database was down.
    Unreachable,
    LostRequest,
    /// The database carried it out.
    LostAnswer,
    Answered,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub enum EffectKind {
    Opened,
    /// `version` is the head after the call, if the database could say it.
    Called { call: Call, end: CallEnd, version: Option<u64> },
    /// The disk lost its power during a call, and the database went with it.
    LostPower,
    Crashed,
    Restarted,
    /// The database did the work whose time had come.
    Tended { version: Option<u64> },
    LinkCut,
    LinkHealed,
    ProfileSet,
    ClockAdvanced(Duration),
    ClockSkewed { micros: i64 },
    DiskLimited(Option<u64>),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub struct Effect {
    /// The virtual time since the simulation began.
    pub at: Duration,
    pub kind: EffectKind,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        *final(running) == Some(session),
        can_reach(false, final(running).is_some()),
        out == EffectKind::Opened,
))]
pub(crate) fn opened_effect<T>(running: &mut Option<T>, session: T) -> EffectKind {
    *running = Some(session);
    EffectKind::Opened
}

/// The link and disk must use the same profile when the change becomes visible.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        *final(current) == requested,
        final(current).disk.applied(out.0),
        out.1 == EffectKind::ProfileSet,
))]
pub(crate) fn profile_effect(current: &mut FaultProfile, requested: FaultProfile) -> (rtdb_embedded::DiskFaults, EffectKind) {
    *current = requested;
    (current.disk.on_disk(), EffectKind::ProfileSet)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        *final(current) == cut,
        (out == EffectKind::LinkHealed) <==> can_reach(*final(current), true),
        out == if cut { EffectKind::LinkCut } else { EffectKind::LinkHealed },
))]
pub(crate) fn link_effect(current: &mut bool, cut: bool) -> EffectKind {
    *current = cut;
    if cut { EffectKind::LinkCut } else { EffectKind::LinkHealed }
}

/// Stop the session while the crash profile still prevents durable cleanup.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        *final(running) == None,
        !can_reach(false, final(running).is_some()),
        out == EffectKind::Crashed,
))]
pub(crate) fn crash_effect<T>(running: &mut Option<T>) -> EffectKind {
    *running = None;
    EffectKind::Crashed
}

/// The session stops before the power loss is recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        final(running).is_some() <==> survives_work(old(running).is_some(), lost_power),
        *final(running) == if lost_power { None } else { *old(running) },
        out == if lost_power { Some(EffectKind::LostPower) } else { None },
))]
pub(crate) fn power_effect<T>(running: &mut Option<T>, lost_power: bool) -> Option<EffectKind> {
    if lost_power {
        *running = None;
        Some(EffectKind::LostPower)
    } else {
        None
    }
}

/// Only a successful reopen publishes a session and a restart event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        final(running).is_some() <==> live_after_open(old(running).is_some(), opened.is_ok()),
        match opened {
            Ok(session) => *final(running) == Some(session) && out == Ok(EffectKind::Restarted),
            Err(error) => *final(running) == *old(running) && out == Err(error),
        },
))]
pub(crate) fn restart_effect<T, E>(running: &mut Option<T>, opened: Result<T, E>) -> Result<EffectKind, E> {
    match opened {
        Ok(session) => {
            *running = Some(session);
            Ok(EffectKind::Restarted)
        }
        Err(error) => Err(error),
    }
}

/// A maintenance attempt records the observed head even if storage failed or the clock held it back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0.is_ok() <==> maintenance_completed(work.is_ok(), match work {
            Ok(Lifetime::HeldBack(_)) => true,
            _ => false,
        }),
        out.0 == match work {
            Ok(Lifetime::Done(())) => Ok(()),
            Ok(Lifetime::HeldBack(_)) => Err(clock_error),
            Err(storage) => Err(storage),
        },
        out.1 == (EffectKind::Tended { version }),
))]
pub(crate) fn tend_effect<E>(work: Result<Lifetime<()>, E>, clock_error: E, version: Option<u64>) -> (Result<(), E>, EffectKind) {
    let done = match work {
        Ok(Lifetime::Done(())) => Ok(()),
        Ok(Lifetime::HeldBack(_reading)) => Err(clock_error),
        Err(failure) => Err(failure),
    };
    (done, EffectKind::Tended { version })
}

/// A pending look has no observable effect, regardless of how often the follower polls.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => answer.is_none(),
        Some((value, kind)) => answer == Some(value)
            && kind == (EffectKind::Called { call: Call::Changes, end: CallEnd::Answered, version: None }),
    },
))]
pub(crate) fn follow_effect<T>(answer: Option<T>) -> Option<(T, EffectKind)> {
    match answer {
        None => None,
        Some(found) => Some((found, EffectKind::Called { call: Call::Changes, end: CallEnd::Answered, version: None })),
    }
}

/// Every effect up to the moment when it was taken. Two runs of one seed that make the same calls have the same trace.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Default, Eq, PartialEq)]
pub struct EffectTrace(Vec<Effect>);

#[cfg(verus_keep_ghost)]
verus! {
impl EffectTrace {
    pub closed spec fn entries(&self) -> Seq<Effect> { self.0@ }
}
}

impl EffectTrace {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).entries() == old(self).entries().push(effect),
    ))]
    pub(crate) fn push(&mut self, effect: Effect) { self.0.push(effect); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.entries()))]
    pub fn effects(&self) -> &[Effect] { &self.0 }

    /// The first effect that differs from that of `other`, for the report of a run that does not repeat.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            None => self.entries() == other.entries(),
            Some(i) => i <= self.entries().len() && i <= other.entries().len()
                && (forall|j: int| 0 <= j < i ==> self.entries()[j] == other.entries()[j])
                && (if i < self.entries().len() && i < other.entries().len() {
                    self.entries()[i as int] != other.entries()[i as int]
                } else { end_mismatch(i, self.entries().len() as usize, other.entries().len() as usize) == Some(i) }),
        },
    ))]
    pub fn divergence(&self, other: &Self) -> Option<usize> {
        let mut common = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(invariant
            common <= self.entries().len(),
            common <= other.entries().len(),
            forall|j: int| 0 <= j < common ==> self.entries()[j] == other.entries()[j],
            decreases self.entries().len() - common,
        ))]
        while common < self.0.len() && common < other.0.len() {
            match (self.0.get(common), other.0.get(common)) {
                (Some(left), Some(right)) if *left == *right => {}
                _ => return Some(common),
            }
            common += 1;
        }
        if self.0.len() != other.0.len() { return Some(common); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.entries() =~= other.entries()); }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initial_open_and_profile_changes_publish_the_installed_values() {
        let mut running = None;
        assert_eq!(opened_effect(&mut running, 7), EffectKind::Opened);
        assert_eq!(running, Some(7));
        let mut current = FaultProfile::calm();
        for requested in [FaultProfile::rough(), FaultProfile::calm()] {
            let (rates, event) = profile_effect(&mut current, requested);
            assert_eq!(current, requested);
            assert_eq!(rates, requested.disk.on_disk());
            assert_eq!(event, EffectKind::ProfileSet);
        }
    }

    #[test]
    fn a_failed_reopen_after_power_loss_keeps_the_session_down() {
        let mut running = Some(7);
        assert_eq!(power_effect(&mut running, false), None);
        assert_eq!(running, Some(7));
        assert_eq!(power_effect(&mut running, true), Some(EffectKind::LostPower));
        assert_eq!(running, None);
        assert_eq!(restart_effect(&mut running, Err(42)), Err(42));
        assert_eq!(running, None);
        assert_eq!(restart_effect(&mut running, Ok::<_, u8>(8)), Ok(EffectKind::Restarted));
        assert_eq!(running, Some(8));
    }

    #[test]
    fn maintenance_records_the_head_on_success_clock_refusal_and_storage_failure() {
        use rtdb_value::timestamp::Timestamp;

        let clock = rtdb_embedded::ClockReading { now: Timestamp(10), withheld: Some(Timestamp(100_000_000_000)) };
        let head = EffectKind::Tended { version: Some(7) };
        assert_eq!(tend_effect(Ok(Lifetime::Done(())), 1, Some(7)), (Ok(()), head.clone()));
        assert_eq!(tend_effect(Ok(Lifetime::HeldBack(clock)), 1, Some(7)), (Err(1), head));
        assert_eq!(tend_effect(Err(2), 1, None), (Err(2), EffectKind::Tended { version: None }));
    }

    #[test]
    fn only_a_completed_look_leaves_a_changes_event() {
        assert_eq!(follow_effect(None::<u8>), None);
        let answered = EffectKind::Called { call: Call::Changes, end: CallEnd::Answered, version: None };
        assert_eq!(follow_effect(Some(42)), Some((42, answered)));
    }

    #[test]
    fn a_crash_stops_the_session_even_if_the_link_is_healed() {
        let mut running = Some(7);
        let mut cut = true;
        assert_eq!(crash_effect(&mut running), EffectKind::Crashed);
        assert_eq!(link_effect(&mut cut, false), EffectKind::LinkHealed);
        assert_eq!(crate::link::connected(cut, running), Err(crate::link::Lost::Unreachable));
        assert_eq!(crash_effect(&mut running), EffectKind::Crashed);
        assert_eq!(running, None);
    }

    #[test]
    fn link_events_name_the_resulting_state() {
        let mut cut = false;
        assert_eq!(link_effect(&mut cut, true), EffectKind::LinkCut);
        assert!(cut);
        assert_eq!(link_effect(&mut cut, true), EffectKind::LinkCut);
        assert!(cut);
        assert_eq!(link_effect(&mut cut, false), EffectKind::LinkHealed);
        assert!(!cut);
    }

    #[test]
    fn divergence_stops_at_the_first_missing_or_changed_effect() {
        let mut left = EffectTrace::default();
        let mut right = EffectTrace::default();
        assert_eq!(left.divergence(&right), None);
        left.push(Effect { at: Duration::ZERO, kind: EffectKind::Opened });
        right.push(Effect { at: Duration::ZERO, kind: EffectKind::Opened });
        assert_eq!(left.divergence(&right), None);
        left.push(Effect { at: Duration::from_nanos(1), kind: EffectKind::Crashed });
        assert_eq!(left.divergence(&right), Some(1));
        assert_eq!(right.divergence(&left), Some(1));
        right.push(Effect { at: Duration::ZERO, kind: EffectKind::Crashed });
        right.push(Effect { at: Duration::ZERO, kind: EffectKind::Restarted });
        assert_eq!(left.divergence(&right), Some(1));
    }
}

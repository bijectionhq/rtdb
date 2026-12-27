//! What a simulation did, in order.
#![allow(unexpected_cfgs)]

#[cfg(not(verus_keep_ghost))]
use std::time::Duration;
#[cfg(verus_keep_ghost)]
use {crate::Duration, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: sim_values = RTDB.Serve.SimValues.delta
pub open spec fn activity_delta(current: u64, earlier: u64) -> u64 {
    if current >= earlier { (current - earlier) as u64 } else { 0 }
}

// lean-link: sim_values = RTDB.Serve.SimValues.endMismatch
pub open spec fn end_mismatch(common: usize, left: usize, right: usize) -> Option<usize> {
    if common < left || common < right { Some(common) } else { None }
}
}

/// What a handle asked for.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub enum Call { Submit, Read, Join, Changes, Pin, Unpin, RetainedFloor, RaiseFloor, WitnessedTime, Archive }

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

/// What the disk was asked to do, and how often it did not.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub struct DiskActivity {
    pub reads: u64,
    pub writes: u64,
    pub syncs: u64,
    pub faults: u64,
    pub power_losses: u64,
}

impl DiskActivity {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.reads == activity_delta(self.reads, earlier.reads),
            out.writes == activity_delta(self.writes, earlier.writes),
            out.syncs == activity_delta(self.syncs, earlier.syncs),
            out.faults == activity_delta(self.faults, earlier.faults),
            out.power_losses == activity_delta(self.power_losses, earlier.power_losses),
    ))]
    pub(crate) fn since(self, earlier: Self) -> Self {
        Self {
            reads: self.reads.saturating_sub(earlier.reads),
            writes: self.writes.saturating_sub(earlier.writes),
            syncs: self.syncs.saturating_sub(earlier.syncs),
            faults: self.faults.saturating_sub(earlier.faults),
            power_losses: self.power_losses.saturating_sub(earlier.power_losses),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub enum EffectKind {
    Opened,
    /// `version` is the head after the call, if the database could say it. `disk` is what the call did there.
    Called { call: Call, end: CallEnd, version: Option<u64>, disk: DiskActivity },
    /// The disk lost its power during a call, and the database went with it.
    LostPower,
    Crashed,
    Restarted,
    /// The database did the work whose time had come.
    Tended { version: Option<u64>, disk: DiskActivity },
    LinkCut,
    LinkHealed,
    ProfileSet,
    ClockAdvanced(Duration),
    ClockSkewed { micros: i64 },
    WritebackFailed,
    DiskLimited(Option<u64>),
    LogCorrupted,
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

//! What a simulation did, in order.
use std::time::Duration;

/// What a handle asked for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Call { Submit, Read, Join, Changes, Pin, Unpin, RetainedFloor, RaiseFloor, WitnessedTime, Archive }

/// How a call ended for its caller.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CallEnd {
    /// The link was cut or the database was down.
    Unreachable,
    LostRequest,
    /// The database carried it out.
    LostAnswer,
    Answered,
}

/// File operations observed at the local disk boundary, excluding the keeper’s private WAL sectors.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DiskActivity {
    pub reads: u64,
    pub writes: u64,
    pub syncs: u64,
    pub faults: u64,
    pub power_losses: u64,
}

impl DiskActivity {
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

#[derive(Clone, Debug, Eq, PartialEq)]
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
    DiskLimited(Option<u64>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Effect {
    /// The virtual time since the simulation began.
    pub at: Duration,
    pub kind: EffectKind,
}

/// Every effect up to the moment when it was taken. Two runs of one seed that make the same calls have the same trace.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EffectTrace(Vec<Effect>);

impl EffectTrace {
    pub(crate) fn push(&mut self, effect: Effect) { self.0.push(effect); }

    pub fn effects(&self) -> &[Effect] { &self.0 }

    /// The first effect that differs from that of `other`, for the report of a run that does not repeat.
    pub fn divergence(&self, other: &Self) -> Option<usize> {
        let common = self.0.iter().zip(&other.0).take_while(|(one, two)| one == two).count();
        (common < self.0.len().max(other.0.len())).then_some(common)
    }
}

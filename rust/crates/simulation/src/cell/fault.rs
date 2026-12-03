use std::num::NonZeroU64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FaultInstance {
    pub id: u64,
    pub class: String,
    pub target_kind: String,
    pub target_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EffectOccurrence {
    pub endpoint: String,
    pub operation: String,
    pub occurrence: NonZeroU64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PhaseMarker {
    pub sequence: NonZeroU64,
    pub name: String,
}

#[derive(Debug, Eq, PartialEq)]
pub enum FaultTransition {
    Armed,
    Fired(NonZeroU64),
    Healed(NonZeroU64),
}

#[derive(Debug, Eq, PartialEq)]
pub struct FaultRecord {
    fault: FaultInstance,
    phase: String,
    transition: FaultTransition,
}

impl FaultRecord {
    pub fn fault(&self) -> &FaultInstance {
        &self.fault
    }

    pub fn phase(&self) -> &str {
        &self.phase
    }

    pub fn transition(&self) -> &FaultTransition {
        &self.transition
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct ArmedFault {
    fault: FaultInstance,
    phase: PhaseMarker,
    trigger: EffectOccurrence,
}

impl ArmedFault {
    pub fn arm(
        fault: FaultInstance,
        phase: PhaseMarker,
        trigger: EffectOccurrence,
    ) -> (Self, FaultRecord) {
        let record = FaultRecord {
            fault: fault.clone(),
            phase: phase.name.clone(),
            transition: FaultTransition::Armed,
        };
        (
            Self {
                fault,
                phase,
                trigger,
            },
            record,
        )
    }

    pub fn observe_firing(
        self,
        phase: &PhaseMarker,
        observed: &EffectOccurrence,
        cause: NonZeroU64,
    ) -> Result<(FiredFault, FaultRecord), Self> {
        if &self.phase != phase || &self.trigger != observed || cause <= phase.sequence {
            return Err(self);
        }
        let record = FaultRecord {
            fault: self.fault.clone(),
            phase: self.phase.name,
            transition: FaultTransition::Fired(cause),
        };
        Ok((
            FiredFault {
                fault: self.fault,
                firing_cause: cause,
            },
            record,
        ))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct FiredFault {
    fault: FaultInstance,
    firing_cause: NonZeroU64,
}

impl FiredFault {
    pub fn observe_healing(
        self,
        phase: &PhaseMarker,
        cause: NonZeroU64,
    ) -> Result<FaultRecord, Self> {
        if cause <= self.firing_cause || cause <= phase.sequence {
            return Err(self);
        }
        Ok(FaultRecord {
            fault: self.fault,
            phase: phase.name.clone(),
            transition: FaultTransition::Healed(cause),
        })
    }
}

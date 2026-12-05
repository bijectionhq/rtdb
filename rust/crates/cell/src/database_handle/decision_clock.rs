use rtdb_format::decision_clock::{DecisionObservation, FundedClockSlot};
use rtdb_tx::OrderedClockEvidence;
use rtdb_value::{error::Result, timestamp::Timestamp, position::TxId};

/// The verified receiver observation stored for an accepted transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AcceptedObservation {
    pub observation: DecisionObservation,
    pub slot: Option<FundedClockSlot>,
}

impl AcceptedObservation {
    pub fn decode(bytes: &[u8], accepted: TxId) -> Result<Self> {
        let OrderedClockEvidence { observation, slot } = OrderedClockEvidence::decode(bytes, accepted)?;
        Ok(Self { observation, slot })
    }
}

pub fn matches_funded_reading(issued: DecisionObservation, reading: Timestamp) -> bool {
    rtdb_tx::system_time::clock_slot_reading(issued.instant) == Some(reading)
}

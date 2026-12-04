use crate::{Anomaly, Timestamp, rtdb_v1::Basis};

pub type AppendDecision = std::result::Result<AppendReceipt, AppendError>;

pub struct AppendReceipt {
    pub key: Vec<u8>,
    pub basis: Basis,
    pub reading: Option<Timestamp>,
    pub outcome: AppendOutcome,
}

pub enum AppendOutcome {
    Then,
    Otherwise { failed: Vec<usize> },
    Denied,
    WriterClosed,
    Refused { error: Anomaly, kind: AppendRefusal },
}

#[derive(Clone, Copy)]
pub enum AppendRefusal {
    OwnErasure,
    Bound,
    Claim,
    Other,
}

pub enum AppendError {
    OutsideEarly,
    OutsideLate,
    Other(Anomaly),
}

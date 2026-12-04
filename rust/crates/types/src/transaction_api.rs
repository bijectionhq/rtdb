pub mod request;

use crate::{Anomaly, AnomalyCategory, Timestamp, rtdb_v1::Basis};

pub const BRANCHES_RETIRED: &str = "rtdb/branches-retired";
pub const LATE_DURABILITY: &str = "rtdb.clock/late-durability";
pub const REQUIREMENT_FAILED: &str = "rtdb/requirement-failed";

pub fn branches_retired() -> Anomaly {
    Anomaly::unsupported(BRANCHES_RETIRED, "In-database branches are retired; fork the database instead")
}

pub fn funding_kernel_unavailable() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/funding-kernel-unavailable",
        "A reachable Bijection Kernel is required for live funding",
    )
}

pub struct NativeReceipt {
    pub key: Vec<u8>,
    pub basis: Basis,
    pub system_time: Timestamp,
    pub outcome: NativeOutcome,
    pub replayed: bool,
    pub unreadable_by: Option<Timestamp>,
}

pub enum NativeOutcome {
    Then,
    Otherwise { failed: Vec<usize> },
    Refused(Anomaly),
}

pub struct DecisionClockEvidence {
    pub booking: [u8; 16],
    pub predecessor: Basis,
    pub reading: Timestamp,
    pub before: Timestamp,
}

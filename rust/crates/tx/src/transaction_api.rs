pub mod request;
pub mod settlement;
pub mod submission;

use rtdb_value::{error::{Anomaly, AnomalyCategory}, timestamp::Timestamp, position::WireBasis as Basis};

pub const PHYSICAL_ERASURE: &str = "erasure";
pub const ROW_CUSTODY: &str = "row-custody";
pub const TIMED_TRANSACT: &str = "timed-transact";
pub const TRANSACT_REQUIRES: &str = "transact.requires";
pub const DECISION_CLOCK_OFFER: &str = "transact.decision-clock-offer";
pub const FUNDED_APPOINTMENT: &str = "transact.funded-appointment";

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

pub struct AppointmentEvidence {
    pub booking: [u8; 16],
    pub basis: Basis,
    pub reading: Timestamp,
    pub decision_before: Timestamp,
    pub log: rtdb_value::time::TimedLogCutoff,
}

pub enum NativeTxStatus {
    Ordinary { receipt: NativeReceipt, decision_clock: Option<DecisionClockEvidence> },
    Appointment { receipt: NativeReceipt, evidence: AppointmentEvidence },
    UnknownAppointment,
    UnsupportedAppointment,
}

pub mod workload;

pub trait TransactionAuthorization: Send + Sync {
    /// Rejects an absent principal or a principal without the reference superuser authority.
    fn check_role_membership(&self, database: &str, principal: Option<&str>) -> rtdb_value::error::Result<()>;
}

/// The resolver's durable footprint grant settings, configured from the node configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FootprintGrantOptions {
    /// The optimistic conflicts a work key may absorb before its durable debit is exhausted, where its
    /// `DebitOnConflict` operation names no limit of its own.
    pub optimistic_conflict_limit: std::num::NonZeroU8,
}

impl FootprintGrantOptions {
    pub const DEFAULT_OPTIMISTIC_CONFLICT_LIMIT: std::num::NonZeroU8 = std::num::NonZeroU8::new(3).unwrap();
}

impl Default for FootprintGrantOptions {
    fn default() -> Self { Self { optimistic_conflict_limit: Self::DEFAULT_OPTIMISTIC_CONFLICT_LIMIT } }
}

pub const RANKED_INDEX_DECLARATIONS: &str = "declare.ranked-index";

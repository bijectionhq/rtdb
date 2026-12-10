pub mod request;
pub mod settlement;
pub mod submission;

use rtdb_value::{error::Anomaly, timestamp::Timestamp, coord::Cut as Basis};

pub const PHYSICAL_ERASURE: &str = "erasure";
pub const TIMED_TRANSACT: &str = "timed-transact";
pub const TRANSACT_REQUIRES: &str = "transact.requires";

pub const REQUIREMENT_FAILED: &str = "rtdb/requirement-failed";
/// A native branch declared a table after writing rows of it: every branch applies its declarations first (Pass E §3.2).
pub const DEFINITION_AFTER_ROWS: &str = "rtdb/definition-after-rows";

pub struct NativeReceipt {
    pub key: Vec<u8>,
    pub basis: Basis,
    pub system_time: Timestamp,
    pub outcome: NativeOutcome,
    pub replayed: bool,
    pub unreadable_by: Option<Timestamp>,
    pub cancelled_deadlines: Vec<crate::adapter_request::CancelledDeadline>,
}

pub enum NativeOutcome {
    Then,
    Otherwise { failed: Vec<usize> },
    Refused(Anomaly),
}

pub trait TransactionAuthorization: Send + Sync {
    /// Rejects an absent principal or a principal without the reference superuser authority.
    fn check_role_membership(&self, database: &str, principal: Option<&str>) -> rtdb_value::error::Result<()>;
}

pub const RANKED_INDEX_DECLARATIONS: &str = "declare.ranked-index";

pub mod request;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod settlement;
pub mod submission;

use {rtdb_value::{error::Anomaly, timestamp::Timestamp, coord::Cut as Basis}, rtdb_domain::retry_identity::RetryIdentity};

pub const PHYSICAL_ERASURE: &str = "erasure";
pub const TIMED_TRANSACT: &str = "timed-transact";
pub const TRANSACT_REQUIRES: &str = "transact.requires";


pub struct NativeReceipt {
    pub key: RetryIdentity,
    pub basis: Basis,
    pub system_time: Timestamp,
    pub outcome: NativeOutcome,
    pub replayed: bool,
    pub unreadable_by: Option<Timestamp>,
    pub cancelled_deadlines: Vec<rtdb_typed_model::submit::CancelledDeadline>,
    /// The admission evidence committed with this write's events: present only on the reply of the write that
    /// committed them.
    pub admission: Option<rtdb_schema_vocab::event::EventAdmission>,
}

pub enum NativeOutcome {
    Then,
    Otherwise { failed: Vec<usize> },
    Refused(Anomaly),
}

pub const RANKED_INDEX_DECLARATIONS: &str = "declare.ranked-index";

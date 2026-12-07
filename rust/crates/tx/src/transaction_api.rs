pub mod request;
pub mod settlement;
pub mod submission;

use rtdb_value::{error::Anomaly, timestamp::Timestamp, coord::Cut as Basis};

pub const PHYSICAL_ERASURE: &str = "erasure";
pub const TIMED_TRANSACT: &str = "timed-transact";
pub const TRANSACT_REQUIRES: &str = "transact.requires";

pub const REQUIREMENT_FAILED: &str = "rtdb/requirement-failed";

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

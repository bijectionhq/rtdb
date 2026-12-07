#![recursion_limit = "256"]

pub mod decision_clock;
pub mod decide;
pub mod scheduled_operation;
pub mod resolution;
pub mod transact;
pub mod request;
pub mod log_entry;
pub mod replay;
pub mod restore_proof;
pub mod store_delivery;
pub mod adapter;
pub use decision_clock::{DecisionClock, FundedCutoff, OrderedClockEvidence, WitnessDecisionClock, funding_unsupported};

pub mod values;
pub mod ipc;
pub mod source;
pub mod external_source;
pub mod source_failure;
pub mod guard_attribution;
pub mod idempotency_window;
pub mod replay_submission;
pub mod bounded_retry;
mod tx_resolver;
#[path = "resolver/footprint_grant.rs"]
pub mod footprint_grant;
mod control_order;
mod resolve;
pub mod resolved_tx;
pub mod writer;
pub use resolve::{PredecessorHead, Resolve, ResolveInput, ResolveOutcome, ResolveRequest, tx_id};
pub mod system_time;
pub mod time;
#[cfg(test)]
mod inspection;

pub use values::*;
pub use guard_attribution::attributed_historical_guard_original;
pub use tx_resolver::TxResolver;

pub use idempotency_window::{RECEIPT_WINDOW_MICROS, expiration as idempotency_expiration};

pub fn overflow() -> rtdb_value::error::Anomaly { rtdb_value::error::Anomaly::fault("rtdb.tx/overflow", "Transaction position or allocation exceeded its range") }

pub mod adapter_request;

pub mod adapter_erase;

pub mod transaction_api;

#![recursion_limit = "256"]

mod decision_clock;
pub mod transact;
pub mod adapter;
pub use decision_clock::{DecisionClock, DecisionObservation, FundedCutoff, OrderedClockEvidence, WitnessDecisionClock};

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
pub use resolve::{PredecessorHead, Resolve, ResolveInput, ResolveOutcome, ResolveRequest, ScheduledWrite, TransactionAuthorization, tx_id};
pub mod system_time;
#[cfg(any(test, feature = "test-support"))]
pub mod replica;
mod inspection;
pub use inspection::{OperationRows, OperationValue, decode_operation_rows, visit_operation_rows};

pub use values::*;
pub use guard_attribution::attributed_historical_guard_original;
pub use tx_resolver::TxResolver;

pub use idempotency_window::{RECEIPT_WINDOW_MICROS, expiration as idempotency_expiration};
pub use bounded_retry::BOUNDED_RETRY_METADATA_KEY;

pub mod funded_control;
pub use funded_control::FundedControl;

#[cfg(any(test, feature = "test-support"))]
mod placed_attempt;


pub fn overflow() -> rtdb_types::Anomaly { rtdb_types::Anomaly::fault("rtdb.tx/overflow", "Transaction position or allocation exceeded its range") }

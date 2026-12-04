#![recursion_limit = "256"]

mod decision_clock;
pub mod transact;
pub mod adapter;
pub use decision_clock::{DecisionClock, DecisionObservation, FundedCutoff, OrderedClockEvidence, WitnessDecisionClock};

mod values;
mod ipc;
pub mod source;
pub mod source_failure;
mod guard_attribution;
mod idempotency_window;
mod replay_submission;
mod bounded_retry;
mod resolver;
mod control_order;
mod resolve;
pub mod resolved_tx;
pub mod writer;
pub use resolve::{PredecessorHead, Resolve, ResolveInput, ResolveOutcome, ResolveRequest};
pub mod system_time;
mod replica;
mod submission;
mod inspection;
pub use inspection::{OperationRows, OperationValue, decode_operation_rows, visit_operation_rows};
pub use submission::{PreparedDml, ScheduledOperation, prepare_scheduled_submission, prepare_submission, prepare_submission_with_sql_options};

pub use values::*;
pub use guard_attribution::attributed_historical_guard_original;
pub use resolver::*;
pub use replica::{ReplayedTransaction, decode_replica};

pub use idempotency_window::expiration as idempotency_expiration;
pub use replay_submission::{ReplaySubmission, private_replay_original};
pub use bounded_retry::{BOUNDED_RETRY_METADATA_KEY, bounded_retry_original};

mod funded_control;
pub use funded_control::FundedControl;

mod placed_attempt;

pub use placed_attempt::{PlacedTerminal, PlacedTransferDebt, PlacedTransfer, PlacedDecision, issue_placed_attempt};

fn overflow() -> rtdb_types::Anomaly { rtdb_types::Anomaly::fault("rtdb.tx/overflow", "Transaction position or allocation exceeded its range") }

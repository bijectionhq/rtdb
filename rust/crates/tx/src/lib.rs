#![recursion_limit = "256"]

pub mod decision_clock;
pub mod decide;
pub mod ledger;
pub mod scheduled_operation;
pub mod resolution;
pub mod transact;
pub mod request;
pub mod log_entry;
pub mod replay;
pub mod restore_proof;
pub mod adapter;
pub use decision_clock::{DecisionClock, FundedCutoff, OrderedClockEvidence, WitnessDecisionClock, funding_unsupported};

pub mod values;
pub mod source;
pub mod ingest;
#[path = "resolver/footprint_grant.rs"]
pub mod footprint_grant;
pub mod system_time;
pub mod time;
#[cfg(test)]
mod inspection;

pub use values::*;

pub fn overflow() -> rtdb_value::error::Anomaly { rtdb_value::error::Anomaly::fault("rtdb.tx/overflow", "Transaction position or allocation exceeded its range") }

pub mod adapter_request;

pub mod adapter_erase;

pub mod transaction_api;
pub mod transaction_result;

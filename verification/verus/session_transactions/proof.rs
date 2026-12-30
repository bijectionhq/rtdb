#![feature(proc_macro_hygiene)]

extern crate self as rtdb_domain;
extern crate self as rtdb_schema_vocab;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_tx_contract;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/domain/src/cut_selection.rs"]
pub mod cut_selection;
#[path = "../../../rust/crates/schema-vocab/src/control_modes.rs"]
pub mod control_modes;
#[path = "../../../rust/crates/value/src/error/key.rs"]
pub mod error;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
pub mod coord {
    pub use crate::database::DatabaseId;
}
#[path = "../../../rust/crates/storage-encoding/src/position/key.rs"]
pub mod position;

// Only the default type parameter of the receipts needs a name.
// All transaction decisions are proved for arbitrary error payloads E.
pub mod diagnostic {
    pub type RetainedAnomaly = Vec<u8>;
}
#[path = "../../../rust/crates/tx-contract/src/transaction_result/outcome.rs"]
pub mod transaction_result;
#[path = "../../../rust/crates/session/src/session/commit_result.rs"]
mod commit_result;
#[path = "../../../rust/crates/session/src/session/option_update.rs"]
mod option_update;
mod session {
    pub use crate::{commit_result::CommitResult, option_update::OptionUpdate};
}

#[path = "../../../rust/crates/session/src/txn/access_step.rs"]
pub(crate) mod access_step;
#[path = "../../../rust/crates/session/src/txn/basis.rs"]
pub(crate) mod basis;
#[path = "../../../rust/crates/session/src/txn/unasked_step.rs"]
pub(crate) mod unasked_step;
mod txn {
    pub(crate) use crate::{access_step, basis, unasked_step};
}

#[path = "../../../rust/crates/session/src/session/state/end_step.rs"]
mod end_step;
#[path = "../../../rust/crates/session/src/session/state/session_state_step.rs"]
mod session_state_step;
#[path = "../../../rust/crates/session/src/session/state/install_step.rs"]
mod install_step;
#[path = "../../../rust/crates/session/src/session/state/transaction_step.rs"]
mod transaction_step;

fn main() {}

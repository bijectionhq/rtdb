#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::{database::Version, line::{Lsn, WriterEpoch}}; }
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod error;
#[path = "../../../rust/crates/history/src/history_pin_follow_step.rs"]
mod history_pin_follow_step;
#[path = "../../../rust/crates/history/src/history_pin_order_step.rs"]
mod history_pin_order_step;
#[path = "../../../rust/crates/history/src/history_pin_w29_step.rs"]
mod history_pin_w29_step;
#[path = "../../../rust/crates/history/src/history_pin/policy.rs"]
mod policy;

extern crate self as rtdb_history;
pub mod history_pin {
    pub use crate::policy::{HistoryPinState, SettlesOn, owned, owns_hold};
}
#[path = "../../../rust/crates/fold-persisted/src/history/pins/placing/placing_step.rs"]
mod placing_step;
#[path = "../../../rust/crates/fold-persisted/src/history/pins/placing/decision.rs"]
mod decision;

#[path = "../../../rust/crates/storage-encoding/src/budget/limits.rs"]
mod budget;
#[path = "../../../rust/crates/history/src/pin_charge.rs"]
mod production;
use production as pin_charge;
mod laws;

fn main() {}

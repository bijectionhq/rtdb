#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/value/src/record_field.rs"]
mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
mod database;
pub mod coord { pub use crate::database::Version; }

#[path = "../../../rust/crates/embedded/src/decision_log_step.rs"]
mod decision_log_step;
#[path = "../../../rust/crates/embedded/src/decision_log/volatile_step.rs"]
mod volatile_step;

mod laws;

fn main() {}

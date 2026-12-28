#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/value/src/record_field.rs"]
mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
mod database;
pub mod coord { pub use crate::database::Version; }

#[path = "../../../rust/crates/frame-evidence/src/decision_log_step.rs"]
mod decision_log_step;

mod laws;

fn main() {}

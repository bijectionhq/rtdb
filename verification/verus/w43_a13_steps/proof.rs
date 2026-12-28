#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/refusal/refusal_w43_step.rs"]
mod refusal_w43_step;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/stretch.rs"]
pub mod stretch;

#[path = "../../../rust/crates/log/src/recovery_history/ship_step.rs"]
pub mod ship_step;

mod laws;

fn main() {}

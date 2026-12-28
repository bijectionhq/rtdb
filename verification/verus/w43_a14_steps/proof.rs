#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/stretch.rs"]
pub mod stretch;

#[path = "../../../rust/crates/log/src/recovery_history/ship_step.rs"]
pub mod ship_step;

#[path = "../../../rust/crates/typed-model/src/submit/sorts.rs"]
mod sorts;

mod laws;

fn main() {}

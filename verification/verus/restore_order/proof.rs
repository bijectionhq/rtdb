#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/history/src/basis/interval.rs"]
pub mod interval;

#[path = "../../../rust/crates/restore-plan/src/order_step.rs"]
mod order_step;

mod laws;

fn main() {}

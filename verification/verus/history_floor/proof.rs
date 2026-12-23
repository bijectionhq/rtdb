#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/fold-persisted/src/history/retention/floor.rs"]
mod floor;

mod laws;

fn main() {}

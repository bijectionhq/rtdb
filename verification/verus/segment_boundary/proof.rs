#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/position/key.rs"]
pub mod position;

#[path = "../../../rust/crates/fold-persisted/src/live/boundary.rs"]
mod boundary;
mod laws;

fn main() {}

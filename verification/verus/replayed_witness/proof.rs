#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/log/src/signed_time/replayed.rs"]
pub mod replayed;

#[path = "../../../rust/crates/tx/src/replay/newest_fact.rs"]
pub mod newest_fact;

#[path = "../../../rust/crates/fold-persisted/src/history/witness.rs"]
pub mod witness;

mod laws;

fn main() {}

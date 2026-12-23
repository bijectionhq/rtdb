#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/format/src/page_instants.rs"]
mod page_instants;

#[path = "../../../rust/crates/fold-persisted/src/persisted/page_times.rs"]
mod page_times;

mod laws;

fn main() {}

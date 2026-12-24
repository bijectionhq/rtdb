#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/fold-persisted/src/keyed.rs"]
mod keyed;
#[path = "../../../rust/crates/fold-persisted/src/census/held.rs"]
mod held;
#[path = "../../../rust/crates/fold-persisted/src/census/counter_slots.rs"]
mod counter_slots;

mod laws;

fn main() {}

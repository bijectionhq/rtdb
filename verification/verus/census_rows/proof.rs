#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/keyed.rs"]
pub mod keyed;
#[path = "../../../rust/crates/fold-persisted/src/census/held.rs"]
mod held;
#[path = "../../../rust/crates/fold-persisted/src/census/counter_slots.rs"]
mod counter_slots;

#[path = "../../../rust/crates/fold-persisted/src/census/sums.rs"]
mod sums;

#[path = "../../../rust/crates/fold-persisted/src/census/summary.rs"]
mod summary;
#[path = "../../../rust/crates/fold-persisted/src/census/live_step.rs"]
mod live_step;

mod laws;

fn main() {}

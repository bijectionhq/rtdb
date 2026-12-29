#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-core/src/erasure/posting_step.rs"]
mod posting_step;

#[path = "../../../rust/crates/erasure/src/passes/erasure/taken_step.rs"]
mod taken_step;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/carried_step.rs"]
mod carried_step;

extern crate self as rtdb_value;
extern crate self as rtdb_format;

#[path = "../../../rust/crates/format/src/event/operation.rs"]
pub mod event;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/later.rs"]
mod later;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/shown/step.rs"]
mod shown;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/given_up.rs"]
mod given_up;

mod laws;

fn main() {}

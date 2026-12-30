#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }

#[path = "../../../rust/crates/maintenance/src/compact/cohort_step.rs"]
mod cohort_step;
#[path = "../../../rust/crates/maintenance/src/compact/resolution_step.rs"]
mod resolution_step;
#[path = "../../../rust/crates/maintenance/src/compact/visit_step.rs"]
mod visit_step;

#[path = "../../../rust/crates/maintenance/src/compact/merge_step.rs"]
mod merge_step;
#[path = "../../../rust/crates/query/src/definition_step.rs"]
mod definition_step;
#[path = "../../../rust/crates/query/src/operators/cross_step.rs"]
mod cross_step;

#[path = "../../../rust/crates/fold-persisted/src/head/rewritten_step.rs"]
mod rewritten_step;

mod laws;

fn main() {}

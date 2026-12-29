#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }

#[path = "../../../rust/crates/fold-core/src/temporal/repr/steps.rs"]
mod steps;
#[path = "../../../rust/crates/fold-core/src/temporal/repr/cell_step.rs"]
mod cell_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }

#[path = "../../../rust/crates/erasure/src/passes/erasure/frame_bound.rs"]
mod frame_bound;

#[path = "../../../rust/crates/fold-core/src/erasure/mask_step.rs"]
mod mask_step;

mod laws;

fn main() {}

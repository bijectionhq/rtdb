#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }

#[path = "../../../rust/crates/fold-core/src/erasure/mask_step.rs"]
mod mask_step;

#[path = "../../../rust/crates/fold-core/src/erasure/ledger_mark.rs"]
mod ledger_mark;

mod laws;

fn main() {}

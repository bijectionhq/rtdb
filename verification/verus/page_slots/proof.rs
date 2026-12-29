#![feature(proc_macro_hygiene)]

extern crate self as rtdb_fold_core;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }

#[path = "../../../rust/crates/fold-core/src/erasure/mask_step.rs"]
mod mask_step;

pub mod erasure {
    pub use crate::mask_step::Slot;
}

#[path = "../../../rust/crates/file-rewrite/src/page_values/slot_step.rs"]
mod slot_step;

mod laws;

fn main() {}

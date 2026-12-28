#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_fold_core;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }

#[path = "../../../rust/crates/fold-core/src/erasure/mask_step.rs"]
mod mask_step;

pub mod erasure {
    pub use crate::mask_step::{EventMask, Slot};
}

#[path = "../../../rust/crates/fold-persisted/src/live/state/masked_row.rs"]
mod masked_row;

#[path = "../../../rust/crates/fold-persisted/src/erasure/read_op.rs"]
mod read_op;

#[path = "../../../rust/crates/fold-persisted/src/erasure/event_step.rs"]
mod event_step;

#[path = "../../../rust/crates/fold-persisted/src/unread_cell/evidence.rs"]
mod evidence;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }

#[path = "../../../rust/crates/format/src/event/operation.rs"]
pub mod operation;

#[path = "../../../rust/crates/format/src/event/stored_op.rs"]
pub mod stored_op;

mod laws;

fn main() {}

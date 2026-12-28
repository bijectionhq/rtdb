#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/format/src/batch/event_columns.rs"]
pub mod event_columns;

mod batch {
    pub use crate::event_columns;
}

#[path = "../../../rust/crates/format/src/ipc/projection_step.rs"]
mod projection_step;

#[path = "../../../rust/crates/format/src/ipc/event_projection_step.rs"]
mod event_projection_step;

mod laws;

fn main() {}

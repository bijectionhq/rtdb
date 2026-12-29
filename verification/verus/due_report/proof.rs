#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as uuid;

// UUIDs are only carried. No operation on their representation is used.
#[derive(Clone, Copy)]
pub struct Uuid([u8; 16]);

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/id/table.rs"]
pub mod id;
#[path = "../../../rust/crates/history/src/attachment/due/due_step.rs"]
mod due_step;
#[path = "../../../rust/crates/history/src/attachment/due/purpose.rs"]
mod purpose;

#[path = "../../../rust/crates/history/src/attachment/due/first_step.rs"]
mod first_step;
#[path = "../../../rust/crates/history/src/attachment/due/report_step.rs"]
mod report_step;

mod laws;

#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}

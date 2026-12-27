#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as uuid;

// UUIDs are only carried. No operation on their representation is used.
#[derive(Clone, Copy)]
pub struct Uuid([u8; 16]);

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/id/table.rs"]
pub mod id;
#[path = "../../../rust/crates/attachment/src/timer.rs"]
mod timer;
#[path = "../../../rust/crates/attachment/src/due/due_step.rs"]
mod due_step;
#[path = "../../../rust/crates/attachment/src/due/purpose.rs"]
mod purpose;

#[path = "../../../rust/crates/attachment/src/due/first_step.rs"]
mod first_step;
#[path = "../../../rust/crates/attachment/src/due/report_step.rs"]
mod report_step;

mod laws;

#[path = "../../../rust/crates/value/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}

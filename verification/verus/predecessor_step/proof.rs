#![feature(proc_macro_hygiene)]

extern crate self as rtdb_format;

#[path = "../../../rust/crates/format/src/event/operation.rs"]
mod operation;
pub mod event { pub use crate::operation::Operation; }
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/predecessor_step.rs"]
mod predecessor_step;

mod laws;

fn main() {}

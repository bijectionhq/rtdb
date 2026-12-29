#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/format-keys/src/log_record/operation.rs"]
mod operation;

mod laws;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

#[path = "../../../rust/crates/storage-encoding/src/hll/register_step.rs"]
mod register_step;

#[path = "../../../rust/crates/storage-encoding/src/hll/registers.rs"]
mod registers;

mod laws;

fn main() {}

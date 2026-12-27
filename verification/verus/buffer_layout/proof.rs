#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/field.rs"]
mod field;

#[path = "../../../rust/crates/ipc/src/buffer_layout.rs"]
mod buffer_layout;

mod laws;

fn main() {}

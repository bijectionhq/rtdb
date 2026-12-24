#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/batch_ipc/fragment.rs"]
mod fragment;
#[path = "../../../rust/crates/format/src/batch_ipc/frames.rs"]
mod frames;

mod laws;

fn main() {}

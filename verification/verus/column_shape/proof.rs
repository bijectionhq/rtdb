#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/format/src/ipc/column_shape.rs"]
mod column_shape;

mod laws;

fn main() {}

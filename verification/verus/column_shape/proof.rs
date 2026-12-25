#![feature(proc_macro_hygiene)]

extern crate self as rtdb_columnar;

#[path = "../../../rust/crates/columnar/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/format/src/ipc/column_shape.rs"]
mod column_shape;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_columnar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../rust/crates/value/src/field.rs"]
pub mod field;

#[path = "../../../rust/crates/columnar/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/format/src/batch_ipc/schema_text.rs"]
mod schema_text;

mod laws;

fn main() {}

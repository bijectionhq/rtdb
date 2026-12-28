#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
pub mod field;

#[path = "../../../rust/crates/storage-encoding/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/format/src/batch_ipc/schema_text.rs"]
mod schema_text;

mod laws;

fn main() {}

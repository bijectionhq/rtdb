#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/event/unit_set.rs"]
mod unit_set;

mod laws;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

fn main() {}

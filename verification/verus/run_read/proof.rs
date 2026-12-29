#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/storage-encoding/src/index_key/span.rs"]
pub mod span;
pub mod index_key { pub use crate::span::*; }
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
pub mod field;
#[path = "../../../rust/crates/storage-encoding/src/byte_reader.rs"]
pub mod byte_reader;

#[path = "../../../rust/crates/index-section/src/section/run_read.rs"]
mod run_read;

mod laws;

fn main() {}

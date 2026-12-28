#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

mod laws;
extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/crypto/src/envelope_step.rs"]
mod envelope_step;
#[path = "../../../rust/crates/crypto/src/cbor.rs"]
mod cbor;
#[path = "../../../rust/crates/storage-encoding/src/byte_reader.rs"]
mod byte_reader;
#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;

fn main() {}

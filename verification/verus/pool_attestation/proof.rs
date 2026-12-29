#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

extern crate self as rtdb_value;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/crypto/src/evidence_step.rs"]
mod evidence_step;
#[path = "../../../rust/crates/crypto/src/cbor.rs"]
mod cbor;
#[path = "../../../rust/crates/crypto/src/der_step.rs"]
mod der_step;
#[path = "../../../rust/crates/storage-encoding/src/byte_reader.rs"]
mod byte_reader;
#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

mod laws;

use der_step::SignatureAlgorithm;

fn main() {}

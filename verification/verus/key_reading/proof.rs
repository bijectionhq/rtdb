#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
mod bound;
#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
mod ordered;
#[path = "../../../rust/crates/storage-encoding/src/index_key/field.rs"]
mod field;
#[path = "../../../rust/crates/storage-encoding/src/index_key/component.rs"]
mod component;
#[path = "../../../rust/crates/storage-encoding/src/index_key/value.rs"]
mod value;
#[path = "../../../rust/crates/storage-encoding/src/index_key/fields.rs"]
mod fields;

mod laws;

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;

fn main() {}

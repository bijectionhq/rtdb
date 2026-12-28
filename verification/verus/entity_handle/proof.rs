#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;
#[path = "../../../rust/crates/storage-encoding/src/id/handle.rs"]
mod handle;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
mod lex_native;
#[path = "../../../rust/crates/storage-encoding/src/id/entity.rs"]
mod entity;

mod laws;

fn main() {}

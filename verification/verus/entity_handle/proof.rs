#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/value/src/signed_word.rs"]
mod signed_word;
#[path = "../../../rust/crates/value/src/id/handle.rs"]
mod handle;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
mod lex_native;
#[path = "../../../rust/crates/value/src/id/entity.rs"]
mod entity;

mod laws;

fn main() {}

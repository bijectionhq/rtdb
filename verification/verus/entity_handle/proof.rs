#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/value/src/signed_word.rs"]
mod signed_word;
#[path = "../../../rust/crates/value/src/id/handle.rs"]
mod handle;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/value/src/field.rs"]
mod field;
#[path = "../../../rust/crates/value/src/byte_reader.rs"]
mod byte_reader;

mod laws;

fn main() {}

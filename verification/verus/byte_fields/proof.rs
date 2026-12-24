#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/field.rs"]
mod field;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;

mod laws;

fn main() {}

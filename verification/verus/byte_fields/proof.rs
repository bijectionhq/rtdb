#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/field.rs"]
mod field;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;

mod laws;

fn main() {}

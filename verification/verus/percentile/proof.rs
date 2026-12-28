#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;

#[path = "../../../rust/crates/storage-encoding/src/percentile.rs"]
mod production;

fn main() {}

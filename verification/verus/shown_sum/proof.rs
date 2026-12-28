#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/storage-encoding/src/shown_sum.rs"]
mod production;

mod laws;

fn main() {}

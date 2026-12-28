#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/storage-encoding/src/demand.rs"]
pub mod demand;
#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

fn main() {}

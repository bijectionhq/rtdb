#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../rust/crates/fold-core/src/temporal/time_map/batch_key.rs"]
mod batch_key;

mod laws;

fn main() {}

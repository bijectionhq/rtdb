#![feature(proc_macro_hygiene)]

// The mounted source names the crate that owns the number codec.
extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/format/src/timeseries/int_step.rs"]
mod int_step;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;

mod laws;

fn main() {}

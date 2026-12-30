#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/scalar/src/key_order.rs"]
pub mod key_order;

#[path = "../../../rust/crates/query/src/operators/truth_rows.rs"]
mod truth_rows;

mod laws;

fn main() {}

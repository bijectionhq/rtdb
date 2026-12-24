#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/value/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/value/src/key_order.rs"]
pub mod key_order;

#[path = "../../../rust/crates/query-operators/src/truth_rows.rs"]
mod truth_rows;

mod laws;

fn main() {}

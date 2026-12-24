#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/value/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/value/src/key_order.rs"]
pub mod key_order;

#[path = "../../../rust/crates/value/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/value/src/scalar_order.rs"]
pub mod scalar_order;

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
pub mod byte_order_keys;

#[path = "../../../rust/crates/value/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/value/src/flat_truth.rs"]
pub mod flat_truth;

#[path = "../../../rust/crates/query-operators/src/truth_rows.rs"]
mod truth_rows;

#[path = "../../../rust/crates/query-operators/src/flat_scan.rs"]
mod flat_scan;

#[path = "../../../rust/crates/format/src/key_bound.rs"]
pub mod key_bound;

mod laws;

fn main() {}

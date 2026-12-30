#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/scalar/src/key_order.rs"]
pub mod key_order;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;

#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/storage-encoding/src/flat_truth.rs"]
pub mod flat_truth;

#[path = "../../../rust/crates/query/src/operators/truth_rows.rs"]
mod truth_rows;

#[path = "../../../rust/crates/query/src/operators/flat_scan.rs"]
mod flat_scan;

#[path = "../../../rust/crates/format/src/key_bound.rs"]
pub mod key_bound;

mod laws;

fn main() {}

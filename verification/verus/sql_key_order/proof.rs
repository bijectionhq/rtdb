#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/format-keys/src/ordered_index_key/family.rs"]
pub mod family;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;

#[path = "../../../rust/crates/scalar/src/decimal_order.rs"]
pub mod decimal_order;

#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;

#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
pub mod ordered;

#[path = "../../../rust/crates/storage-encoding/src/index_key/field.rs"]
pub mod field;

#[path = "../../../rust/crates/storage-encoding/src/index_key/order.rs"]
pub mod order;

#[path = "../../../rust/crates/storage-encoding/src/index_key/comparison.rs"]
pub mod comparison;

mod laws;

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;

fn main() {}

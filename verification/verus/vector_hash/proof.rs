#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/storage-encoding/src/tree.rs"]
pub mod tree;
#[path = "../../../rust/crates/columnar/src/hash/family.rs"]
mod family;

#[path = "../../../rust/crates/columnar/src/hash_step.rs"]
mod hash_step;

mod laws;

fn main() {}

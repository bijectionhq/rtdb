#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/value/src/canonical.rs"]
mod canonical;
#[path = "../../../rust/crates/value/src/framing.rs"]
mod framing;
#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;
#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
mod time_unit;
mod logical { pub use crate::time_unit::TimeUnit; }
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/scalar/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
mod scalar_order;
#[path = "../../../rust/crates/storage-encoding/src/tree.rs"]
mod tree;
#[path = "../../../rust/crates/storage-encoding/src/held.rs"]
mod held;
#[path = "../../../rust/crates/storage-encoding/src/identity.rs"]
mod identity;
#[path = "../../../rust/crates/storage-encoding/src/same_value.rs"]
mod same_value;
#[path = "../../../rust/crates/storage-encoding/src/value/pairs.rs"]
mod pairs;
mod laws;

fn main() {}

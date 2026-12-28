#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

extern crate self as rtdb_scalar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/storage-encoding/src/tree.rs"]
pub mod tree;
#[path = "../../../rust/crates/storage-encoding/src/order/matching.rs"]
pub mod matching;

#[path = "../../../rust/crates/typed-model/src/changes/delivery.rs"]
pub mod delivery;
pub mod changes { pub use crate::delivery; }
#[path = "../../../rust/crates/typed-model/src/changes/whole_step.rs"]
mod whole_step;

#[path = "../../../rust/crates/host/src/meters/pending_retirements_step.rs"]
mod pending_retirements_step;

mod laws;

fn main() {}

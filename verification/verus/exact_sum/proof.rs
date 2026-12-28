#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/limbs.rs"]
pub mod limbs;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;

#[path = "../../../rust/crates/scalar/src/sum_total.rs"]
pub mod sum_total;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/state.rs"]
pub mod state;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/nearest.rs"]
pub mod nearest;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/magnitude.rs"]
pub mod magnitude;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/digits.rs"]
pub mod digits;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/wide_step.rs"]
pub mod wide_step;

pub mod wide;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/ratio.rs"]
pub mod ratio;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/answer.rs"]
pub mod answer;

mod laws;

fn main() {}

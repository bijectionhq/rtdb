#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/limbs.rs"]
pub mod limbs;

#[path = "../../../rust/crates/value/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/value/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/value/src/scalar_order.rs"]
pub mod scalar_order;

#[path = "../../../rust/crates/value/src/sum_total.rs"]
pub mod sum_total;

#[path = "../../../rust/crates/value/src/exact_sum/state.rs"]
pub mod state;

#[path = "../../../rust/crates/value/src/exact_sum/nearest.rs"]
pub mod nearest;

#[path = "../../../rust/crates/value/src/exact_sum/magnitude.rs"]
pub mod magnitude;

#[path = "../../../rust/crates/value/src/exact_sum/digits.rs"]
pub mod digits;

pub mod wide;

#[path = "../../../rust/crates/value/src/exact_sum/ratio.rs"]
pub mod ratio;

#[path = "../../../rust/crates/value/src/exact_sum/answer.rs"]
pub mod answer;

mod laws;

fn main() {}

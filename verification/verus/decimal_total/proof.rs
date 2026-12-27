#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/limbs.rs"]
pub mod limbs;

#[path = "../../../rust/crates/value/src/exact_sum/state.rs"]
pub mod state;

#[path = "../../../rust/crates/value/src/exact_sum/coefficients.rs"]
pub mod coefficients;

mod laws;

fn main() {}

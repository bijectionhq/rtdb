#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/truth.rs"]
mod truth;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;

#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
mod scalar_order;

#[path = "../../../rust/crates/scalar/src/decimal_order.rs"]
mod production;

mod laws;

fn main() {}

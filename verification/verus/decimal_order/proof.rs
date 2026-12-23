#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/truth.rs"]
mod truth;

#[path = "../../../rust/crates/value/src/float_bits.rs"]
mod float_bits;

#[path = "../../../rust/crates/value/src/scalar_order.rs"]
mod scalar_order;

#[path = "../../../rust/crates/value/src/decimal_order.rs"]
mod production;

mod laws;

fn main() {}

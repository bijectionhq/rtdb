#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/scalar/src/native_order.rs"]
mod native_order;

mod laws;

fn main() {}

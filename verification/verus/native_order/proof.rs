#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/value/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/value/src/native_order.rs"]
mod native_order;

mod laws;

fn main() {}

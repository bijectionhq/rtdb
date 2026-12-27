#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/scalar/src/nearest_integer.rs"]
pub mod nearest_integer;

mod laws;

fn main() {}

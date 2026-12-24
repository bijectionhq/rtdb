#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/comparison.rs"]
mod comparison;
#[path = "../../../rust/crates/value/src/lookup.rs"]
mod lookup;

mod laws;

fn main() {}

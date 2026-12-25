#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/keyed.rs"]
pub mod keyed;
#[path = "../../../rust/crates/value/src/keyed_index.rs"]
pub mod keyed_index;
mod laws;

fn main() {}

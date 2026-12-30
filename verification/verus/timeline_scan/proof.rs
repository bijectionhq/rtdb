#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/bounds/src/bound/timeline/span.rs"]
mod span;
#[path = "../../../rust/crates/bounds/src/bound/timeline/scan.rs"]
mod scan;
#[path = "../../../rust/crates/bounds/src/bound/timeline/at_order.rs"]
mod at_order;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the lookup.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/scalar/src/lookup.rs"]
pub mod lookup;
#[path = "../../../rust/crates/typed/src/maintained/counts.rs"]
pub mod counts;
#[path = "../../../rust/crates/typed/src/maintained/bags.rs"]
pub mod bags;
#[path = "../../../rust/crates/typed/src/maintained/keyed_bags.rs"]
pub mod keyed_bags;

mod laws;

fn main() {}

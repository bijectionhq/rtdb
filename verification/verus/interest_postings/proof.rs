#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;

mod laws;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/interval_step.rs"]
mod interval_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/interval_tree.rs"]
mod interval_tree;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/posting_step.rs"]
mod posting_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/read_step.rs"]
mod read_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests/witness_step.rs"]
mod witness_step;
#[path = "../../../rust/crates/typed-model/src/filter/places.rs"]
mod places;

fn main() {}

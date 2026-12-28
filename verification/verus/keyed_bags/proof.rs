#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the lookup.
extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/scalar/src/lookup.rs"]
pub mod lookup;
#[path = "../../../rust/crates/typed-model/src/maintained/counts.rs"]
pub mod counts;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/bags.rs"]
pub mod bags;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/keyed_bags.rs"]
pub mod keyed_bags;

mod laws;

pub(crate) mod maintained {
    pub(crate) use crate::counts;
    pub(crate) use crate::counts::Refusal;
}

fn main() {}

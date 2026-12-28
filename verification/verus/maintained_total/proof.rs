#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns limbs and powers of ten.
extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/limbs.rs"]
pub mod limbs;

#[path = "../../../rust/crates/scalar/src/tens.rs"]
pub mod tens;

#[path = "../../../rust/crates/typed-model/src/maintained/counts.rs"]
pub mod counts;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum.rs"]
pub mod exact_sum;

#[path = "../../../rust/crates/typed-engine/src/operators/maintained/publication.rs"]
pub mod publication;

pub(crate) mod maintained {
    pub(crate) use crate::counts::Refusal;
}

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/typed-model/src/maintained/counts.rs"]
pub mod counts;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/failed_pairs.rs"]
pub mod failed_pairs;

mod laws;

pub(crate) mod maintained {
    pub(crate) use crate::counts::Refusal;
}

fn main() {}

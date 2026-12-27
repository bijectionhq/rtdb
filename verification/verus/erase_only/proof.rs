#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

use vstd::prelude::*;

verus! {
pub enum Mutation { Erase(u64), Other(u64) }
}

#[path = "../../../rust/crates/typed-engine/src/submit/erase_only.rs"]
pub mod erase_only;

pub(crate) mod submit {
    pub(crate) use crate::Alternative;
    pub(crate) use crate::Condition;
    pub(crate) use crate::Mutation;
}

fn main() {}

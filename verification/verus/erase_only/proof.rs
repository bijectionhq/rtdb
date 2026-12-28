#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;
extern crate self as rtdb_submit;

use vstd::prelude::*;

verus! {
pub enum Mutation { Erase(u64), Other(u64) }
}

#[path = "../../../rust/crates/query/src/submit/erase_only.rs"]
pub mod erase_only;
#[path = "../../../rust/crates/adapter-services/src/protocol/native/erasure.rs"]
mod erasure;

pub(crate) mod submit {
    pub(crate) use crate::Mutation;
}

fn main() {}

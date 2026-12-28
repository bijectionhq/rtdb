#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-registers/src/records/witness_step.rs"]
mod witness_step;
#[path = "../../../rust/crates/cell-registers/src/records/authority_cut/authority_cut_w42_step.rs"]
mod authority_cut_w42_step;
#[path = "../../../rust/crates/typed-model/src/read/reader_reach.rs"]
pub(crate) mod reader_reach;
extern crate self as rtdb_typed_model;
mod read {
    pub(crate) use crate::reader_reach;
}
#[path = "../../../rust/crates/query/src/sections/read/read_w42_step.rs"]
mod read_w42_step;

use witness_step::Family;

mod laws;

fn main() {}

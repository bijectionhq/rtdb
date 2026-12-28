#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-engine/src/operators/seek/seek_step.rs"]
mod seek_step;
#[path = "../../../rust/crates/typed-model/src/planning/planning_step.rs"]
mod planning_step;
#[path = "../../../rust/crates/typed-model/src/query_witness/query_witness_step.rs"]
mod query_witness_step;
#[path = "../../../rust/crates/typed-model/src/query/query_step.rs"]
mod query_step;
#[path = "../../../rust/crates/typed-model/src/read/primary/primary_step.rs"]
mod primary_step;
#[path = "../../../rust/crates/typed-memory/src/memory/purge_step.rs"]
mod purge_step;

#[path = "../../../rust/crates/typed-model/src/seek/prefix.rs"]
pub mod prefix;
extern crate self as rtdb_typed_model;
pub mod seek { pub use crate::prefix; }

mod laws;

fn main() {}

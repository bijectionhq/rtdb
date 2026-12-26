#![feature(proc_macro_hygiene)]

extern crate self as rtdb_plan;

#[path = "../../../rust/crates/plan/src/join_push.rs"]
pub mod join_push;
pub use join_push::JoinKind;

#[path = "../../../rust/crates/query-operators/src/row_batch_policy/demand.rs"]
mod demand;

fn main() {}

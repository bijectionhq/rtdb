#![feature(proc_macro_hygiene)]

extern crate self as rtdb_lang;

#[path = "../../../rust/crates/lang/src/scalar_id.rs"]
mod scalar_id;
#[path = "../../../rust/crates/lang/src/call_id.rs"]
mod call_id;
pub use call_id::AggregateId;
#[path = "../../../rust/crates/plan/src/relation/aggregate_op.rs"]
mod aggregate_op;
pub use aggregate_op::AggregateOp;

#[path = "../../../rust/crates/query/src/snapshot_step.rs"]
mod snapshot_step;
#[path = "../../../rust/crates/query-operators/src/batch_keys_step.rs"]
mod batch_keys_step;
#[path = "../../../rust/crates/query-operators/src/batch_join_step.rs"]
mod batch_join_step;
#[path = "../../../rust/crates/lang/src/arithmetic_step.rs"]
mod arithmetic_step;
#[path = "../../../rust/crates/plan/src/catalog_step.rs"]
mod catalog_step;
#[path = "../../../rust/crates/plan/src/binary_op.rs"]
mod binary_op;
#[path = "../../../rust/crates/plan/src/join_push.rs"]
mod join_push;
#[path = "../../../rust/crates/plan/src/decorrelate_step.rs"]
mod decorrelate_step;

mod laws;

fn main() {}

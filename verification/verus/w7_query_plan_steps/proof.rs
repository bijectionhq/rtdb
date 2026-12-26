#![feature(proc_macro_hygiene)]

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

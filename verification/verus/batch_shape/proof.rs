#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/batch_shape.rs"]
mod batch_shape;
#[path = "../../../rust/crates/query-operators/src/keys/selection/selection_step.rs"]
mod selection_step;
#[path = "../../../rust/crates/query-operators/src/batches_step.rs"]
mod batches_step;
#[path = "../../../rust/crates/query-operators/src/cross_step.rs"]
mod cross_step;
#[path = "../../../rust/crates/query-operators/src/record_step.rs"]
mod record_step;
#[path = "../../../rust/crates/query-operators/src/result/funding.rs"]
mod funding;

mod laws;

fn main() {}

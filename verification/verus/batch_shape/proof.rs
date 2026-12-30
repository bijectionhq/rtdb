#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query/src/operators/batch_shape.rs"]
mod batch_shape;
#[path = "../../../rust/crates/query/src/operators/keys/selection/selection_step.rs"]
mod selection_step;
#[path = "../../../rust/crates/query/src/operators/batches_step.rs"]
mod batches_step;
#[path = "../../../rust/crates/query/src/operators/cross_step.rs"]
mod cross_step;
#[path = "../../../rust/crates/query/src/operators/record_step.rs"]
mod record_step;
#[path = "../../../rust/crates/query/src/operators/result/funding.rs"]
mod funding;

mod laws;

fn main() {}

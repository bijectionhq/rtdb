#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/live/state/staged/staged_step.rs"]
mod staged_step;
#[path = "../../../rust/crates/iam/src/grant_types.rs"]
mod grant_types;
#[path = "../../../rust/crates/iam/src/iam_step.rs"]
mod iam_step;
extern crate self as rtdb_plan;
#[path = "../../../rust/crates/plan/src/binary_op.rs"]
mod binary_op;
pub use binary_op::BinaryOp;
#[path = "../../../rust/crates/query-operators/src/expressions/expressions_step.rs"]
mod expressions_step;
#[path = "../../../rust/crates/erasure/src/domain_collection/collection_step.rs"]
mod collection_step;
#[path = "../../../rust/crates/telemetry/src/logging/logging_step.rs"]
mod logging_step;
#[path = "../../../rust/crates/deploy/src/deployment/deployment_step.rs"]
mod deployment_step;

mod laws;

fn main() {}

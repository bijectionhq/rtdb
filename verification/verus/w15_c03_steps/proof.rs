#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/live/state/staged/staged_step.rs"]
mod staged_step;
#[path = "../../../rust/crates/deploy/src/iam/iam_step.rs"]
mod iam_step;
#[path = "../../../rust/crates/query-operators/src/expressions/expressions_step.rs"]
mod expressions_step;
#[path = "../../../rust/crates/cell/src/erasure_bridge/erasure_bridge_step.rs"]
mod erasure_bridge_step;
#[path = "../../../rust/crates/host/src/logging/logging_step.rs"]
mod logging_step;
#[path = "../../../rust/crates/deploy/src/deployment/deployment_step.rs"]
mod deployment_step;

mod laws;

fn main() {}

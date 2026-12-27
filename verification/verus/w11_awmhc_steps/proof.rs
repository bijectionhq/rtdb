#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cow-tree/src/cow_tree_step.rs"]
pub mod cow_tree_step;

#[path = "../../../rust/crates/adapter-services/src/cell/lifecycle/hosted_step.rs"]
pub mod hosted_step;

#[path = "../../../rust/crates/adapter-services/src/protocol/interests/interests_step.rs"]
pub mod interests_step;

#[path = "../../../rust/crates/adapter-services/src/protocol/status/status_step.rs"]
pub mod status_step;

#[path = "../../../rust/crates/history/src/history_pin_step.rs"]
pub mod history_pin_step;

#[path = "../../../rust/crates/writer/src/pipeline/writer/publication_flow_step.rs"]
pub mod publication_flow_step;

#[path = "../../../rust/crates/writer/src/speculation/speculation_step.rs"]
pub mod speculation_step;

#[path = "../../../rust/crates/maintenance/src/job_plan_step.rs"]
pub mod job_plan_step;

mod laws;

fn main() {}

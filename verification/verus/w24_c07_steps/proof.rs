#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/query/page_admission/page_admission_step.rs"]
mod page_admission_step;
#[path = "../../../rust/crates/adapter-services/src/cell/heads/route/page_step.rs"]
mod page_step;
#[path = "../../../rust/crates/cell/src/lifecycle/incident/incident_step.rs"]
mod incident_step;
#[path = "../../../rust/crates/host/src/follower/follower_step.rs"]
mod follower_step;
#[path = "../../../rust/crates/query/src/sort/sort_step.rs"]
mod sort_step;

mod laws;

fn main() {}

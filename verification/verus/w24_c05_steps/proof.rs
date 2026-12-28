#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/idle_owner/call_step.rs"]
mod call_step;
#[path = "../../../rust/crates/host/src/jobs/jobs_step.rs"]
mod jobs_step;
#[path = "../../../rust/crates/query/src/capture/capture_step.rs"]
mod capture_step;

mod laws;

fn main() {}

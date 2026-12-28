#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/maintenance/src/failure/failure_step.rs"]
mod failure_step;
#[path = "../../../rust/crates/file-rewrite/src/findings/findings_step.rs"]
mod findings_step;
#[path = "../../../rust/crates/maintenance/src/jobs/jobs_step.rs"]
mod jobs_step;

mod laws;

fn main() {}

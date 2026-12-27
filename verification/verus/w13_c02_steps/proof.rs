#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/time/time_step.rs"]
mod time_step;
#[path = "../../../rust/crates/log/src/sealed_frame/sealed_frame_step.rs"]
mod sealed_frame_step;
#[path = "../../../rust/crates/log/src/segment_log/commitment/commitment_step.rs"]
mod commitment_step;
#[path = "../../../rust/crates/log/src/signed_time/signed_time_step.rs"]
mod signed_time_step;
#[path = "../../../rust/crates/maintenance/src/failure/failure_step.rs"]
mod failure_step;
#[path = "../../../rust/crates/file-rewrite/src/findings/findings_step.rs"]
mod findings_step;
#[path = "../../../rust/crates/maintenance/src/jobs/jobs_step.rs"]
mod jobs_step;

mod laws;

fn main() {}

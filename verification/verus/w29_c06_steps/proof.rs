#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/feed_coverage/decision.rs"]
mod decision;
#[path = "../../../rust/crates/frame-evidence/src/fence_evidence_w29_step.rs"]
mod fence_evidence_w29_step;
#[path = "../../../rust/crates/typed-model/src/submit/submit_w29_step.rs"]
mod submit_w29_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/submission/submission_w29_step.rs"]
mod submission_w29_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_changes_w29_step.rs"]
mod adapter_changes_w29_step;

mod laws;

fn main() {}

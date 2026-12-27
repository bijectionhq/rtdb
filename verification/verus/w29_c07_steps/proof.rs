#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/frame-evidence/src/historical_cut/historical_cut_step.rs"]
mod historical_cut_step;
#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/encounters/encounters_w29_step.rs"]
mod encounters_w29_step;
#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/cut_evidence_w29_step.rs"]
mod cut_evidence_w29_step;
#[path = "../../../rust/crates/writer/src/pipeline/fork/fork_w29_step.rs"]
mod fork_w29_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/disposal_evidence_w29_step.rs"]
mod disposal_evidence_w29_step;

mod laws;

fn main() {}

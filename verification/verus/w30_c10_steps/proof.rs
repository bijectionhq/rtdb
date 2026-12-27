#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/buffer-pool/src/pool/pool_step.rs"]
mod pool_step;
#[path = "../../../rust/crates/vlog/src/gc/gc_step.rs"]
mod gc_step;
#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/cut_evidence_w30_step.rs"]
mod cut_evidence_w30_step;

mod laws;

fn main() {}

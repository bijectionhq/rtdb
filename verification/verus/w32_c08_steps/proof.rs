#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/effects/src/journal_step.rs"]
mod journal_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/collection_w32_step.rs"]
mod collection_w32_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/writer_w32_step.rs"]
mod writer_w32_step;
#[path = "../../../rust/crates/frame-evidence/src/certificate_w32_step.rs"]
mod certificate_w32_step;

mod laws;

fn main() {}

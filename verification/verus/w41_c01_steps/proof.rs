#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx-contract/src/write_intent/write_intent_w41_step.rs"]
mod write_intent_w41_step;
#[path = "../../../rust/crates/tx-contract/src/receipt_status/receipt_status_w41_step.rs"]
mod receipt_status_w41_step;
#[path = "../../../rust/crates/host/src/admission_roots/admission_roots_w41_step.rs"]
mod admission_roots_w41_step;
#[path = "../../../rust/crates/adapter-api/src/typed/submit_refusal/submit_refusal_w41_step.rs"]
mod submit_refusal_w41_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/swap/swap_w41_step.rs"]
mod swap_w41_step;
#[path = "../../../rust/crates/fold-persisted/src/history/table_versions/table_versions_w41_step.rs"]
mod table_versions_w41_step;
#[path = "../../../rust/crates/writer/src/pipeline/backup/backup_w41_step.rs"]
mod backup_w41_step;
#[path = "../../../rust/crates/frame-evidence/src/fence_evidence_w29_step.rs"]
mod fence_evidence_w29_step;

mod laws;

fn main() {}

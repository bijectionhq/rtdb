#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/desk/admission/admission_w41_step.rs"]
mod admission_w41_step;
#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/cut_evidence_w41_step.rs"]
mod cut_evidence_w41_step;
#[path = "../../../rust/crates/writer/src/recovery/recovery_w41_step.rs"]
mod recovery_w41_step;
#[path = "../../../rust/crates/domain/src/table_versions/table_versions_w41_step.rs"]
mod table_versions_w41_step;
#[path = "../../../rust/crates/log/src/database_scope/terminal_segments/terminal_segments_w41_step.rs"]
mod terminal_segments_w41_step;
#[path = "../../../rust/crates/session/src/connection/write_retry/write_retry_w41_step.rs"]
mod write_retry_w41_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-registers/src/records/principal_receipt_births/births_step.rs"]
mod births_step;
#[path = "../../../rust/crates/cell-registers/src/records/receipt_reclamation/receipt_reclamation_step.rs"]
mod receipt_reclamation_step;
#[path = "../../../rust/crates/cell-registers/src/records/restore/restore_w50_step.rs"]
mod restore_w50_step;
#[path = "../../../rust/crates/cell-registers/src/records/terminal_evidence_cutover/terminal_evidence_cutover_w50_step.rs"]
mod terminal_evidence_cutover_w50_step;
#[path = "../../../rust/crates/cell-registers/src/standing/standing_w50_step.rs"]
mod standing_w50_step;

mod laws;

fn main() {}

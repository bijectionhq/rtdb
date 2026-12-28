#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/erasure/src/passes/collection/collection_w50_step.rs"]
mod collection_w50_step;
#[path = "../../../rust/crates/erasure/src/passes/collector/collector_w50_step.rs"]
mod collector_w50_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/erasure_step.rs"]
mod erasure_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/successors/step.rs"]
mod successors_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/swap/swap_w50_step.rs"]
mod swap_w50_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/disposal_evidence/disposal_evidence_w50_step.rs"]
mod disposal_evidence_w50_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/disposal_evidence/uncertified/uncertified_step.rs"]
mod uncertified_step;

mod laws;

fn main() {}

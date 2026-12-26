#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/score_step.rs"]
mod score_step;
#[path = "../../../rust/crates/value/src/record_reader_step.rs"]
mod record_reader_step;
#[path = "../../../rust/crates/fold-persisted/src/history/reaction_retirement/fields.rs"]
mod retirement_fields;
#[path = "../../../rust/crates/fold-persisted/src/persisted/point_evidence.rs"]
mod point_evidence;
#[path = "../../../rust/crates/domain/src/claim_step.rs"]
mod claim_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/staged_step.rs"]
mod staged_step;
#[path = "../../../rust/crates/value/src/position_step.rs"]
mod position_step;

mod laws;

fn main() {}

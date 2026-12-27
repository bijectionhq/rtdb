#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/history_pin_slot_step.rs"]
mod history_pin_slot_step;
#[path = "../../../rust/crates/cell-registers/src/grant_roots/roots_step.rs"]
mod roots_step;
#[path = "../../../rust/crates/cell-registers/src/records/authority_cut/cut_rule_step.rs"]
mod cut_rule_step;
#[path = "../../../rust/crates/writer/src/pipeline/adapter_submit/submit_step.rs"]
mod submit_step;
#[path = "../../../rust/crates/writer/src/pipeline/replay/evidence_step.rs"]
mod evidence_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/replay/record_step.rs"]
mod record_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim/src/kernel_step.rs"]
mod kernel_step;
#[path = "../../../rust/crates/reclaim/src/disposal_step.rs"]
mod disposal_step;
#[path = "../../../rust/crates/cell/src/lifecycle/ledger_loss_step.rs"]
mod ledger_loss_step;
#[path = "../../../rust/crates/telemetry/src/tracing_step.rs"]
mod tracing_step;
#[path = "../../../rust/crates/query-operators/src/list_collection_step.rs"]
mod list_collection_step;
#[path = "../../../rust/crates/reclaim/src/unit_evidence.rs"]
mod unit_evidence;
#[path = "../../../rust/crates/wire/src/admission_rule.rs"]
mod admission_rule;

mod laws;

fn main() {}

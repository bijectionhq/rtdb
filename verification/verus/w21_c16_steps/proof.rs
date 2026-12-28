#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/diagnostics_step.rs"]
mod diagnostics_step;
#[path = "../../../rust/crates/adapter-services/src/admin/operator_step.rs"]
mod operator_step;
#[path = "../../../rust/crates/log/src/terminal_register_step.rs"]
mod terminal_register_step;
#[path = "../../../rust/crates/reclaim/src/reach_step.rs"]
mod reach_step;
#[path = "../../../rust/crates/columnar/src/documents/floats_step.rs"]
mod floats_step;
#[path = "../../../rust/crates/tx-contract/src/diagnostic/charges.rs"]
mod charges;

mod laws;

fn main() {}

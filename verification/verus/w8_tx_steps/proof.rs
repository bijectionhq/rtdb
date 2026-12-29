#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx-derive/src/family/typed_step.rs"]
pub mod family_typed_step;

#[path = "../../../rust/crates/tx/src/log_entry_step.rs"]
pub mod log_entry_step;

#[path = "../../../rust/crates/tx/src/transact/candidate_step.rs"]
pub mod candidate_step;

#[path = "../../../rust/crates/tx-derive/src/typed/derive_step.rs"]
pub mod derive_step;

#[path = "../../../rust/crates/maintenance/src/typed_projections/typed_projections_step.rs"]
pub mod typed_projections_step;

#[path = "../../../rust/crates/tx/src/transact/state_step.rs"]
pub mod state_step;

mod laws;

fn main() {}

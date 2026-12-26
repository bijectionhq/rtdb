#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-server/src/protocol/continuation_step.rs"]
mod continuation_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/parking_step.rs"]
mod parking_step;
#[path = "../../../rust/crates/keys/src/family_head/recovery/verified_step.rs"]
mod verified_step;
#[path = "../../../rust/crates/keys/src/family_head/recovery/cell/cell_step.rs"]
mod cell_step;
#[path = "../../../rust/crates/maintenance/src/held_units_step.rs"]
mod held_units_step;
#[path = "../../../rust/crates/writer/src/pipeline/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/adapter-api/src/pool_relay_step.rs"]
mod pool_relay_step;

mod laws;

fn main() {}

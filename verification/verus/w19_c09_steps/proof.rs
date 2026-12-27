#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/edep/edep_step.rs"]
mod edep_step;
#[path = "../../../rust/crates/adapter-api/src/typed/encode/encode_step.rs"]
mod encode_step;
#[path = "../../../rust/crates/cell/src/maintenance/due_runner/firing/firing_step.rs"]
mod firing_step;
#[path = "../../../rust/crates/query-operators/src/join_key/join_key_step.rs"]
mod join_key_step;
#[path = "../../../rust/crates/query-operators/src/batch_join_step.rs"]
mod batch_join_step;
#[path = "../../../rust/crates/session/src/capture/capture_step.rs"]
mod capture_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/parking/parking_step.rs"]
mod parking_step;

mod laws;

fn main() {}

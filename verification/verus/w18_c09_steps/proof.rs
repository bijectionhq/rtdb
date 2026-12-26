#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/typed/changes/keyed/keyed_step.rs"]
mod keyed_step;
#[path = "../../../rust/crates/cell/src/agent/admission/slots_step.rs"]
mod slots_step;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/keeper_release/owed_step.rs"]
mod owed_step;
#[path = "../../../rust/crates/tx/src/adapter/frame/frame_step.rs"]
mod frame_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/wake/seating_step.rs"]
mod seating_step;
#[path = "../../../rust/crates/database/src/attached/catalog_step.rs"]
mod catalog_step;

mod laws;

fn main() {}

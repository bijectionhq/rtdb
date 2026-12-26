#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/offset_step.rs"]
mod offset_step;
#[path = "../../../rust/crates/erasure/src/passes/owed_erase_step.rs"]
mod owed_erase_step;
#[path = "../../../rust/crates/index/src/derive_step.rs"]
mod derive_step;
#[path = "../../../rust/crates/writer/src/runtime_step.rs"]
mod runtime_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/movement_step.rs"]
mod movement_step;

mod laws;

fn main() {}

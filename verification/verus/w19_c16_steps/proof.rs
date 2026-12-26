#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/offset_step.rs"]
mod offset_step;
#[path = "../../../rust/crates/plan/src/access_step.rs"]
mod access_step;
#[path = "../../../rust/crates/plan/src/binary_op.rs"]
mod binary_op;
#[path = "../../../rust/crates/plan/src/number_bound.rs"]
mod number_bound;
#[path = "../../../rust/crates/plan/src/physical_step.rs"]
mod physical_step;
#[path = "../../../rust/crates/plan/src/sorted_prefix.rs"]
mod sorted_prefix;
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

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/patch_step.rs"]
mod patch_step;
#[path = "../../../rust/crates/typed-memory/src/memory/state_step.rs"]
mod state_step;
#[path = "../../../rust/crates/cell/src/control/reclamation_step.rs"]
mod reclamation_step;
#[path = "../../../rust/crates/fold-persisted/src/history/fence_floors_step.rs"]
mod fence_floors_step;
#[path = "../../../rust/crates/unit-store/src/lineage/owed_erase_step.rs"]
mod owed_erase_step;
#[path = "../../../rust/crates/plan/src/rules/columns_step.rs"]
mod columns_step;

mod laws;

fn main() {}

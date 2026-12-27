#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_reclaim;

#[path = "../../../rust/crates/reclaim/src/row_fate.rs"]
pub mod row_fate;
#[path = "../../../rust/crates/cell/src/maintenance/due_kind.rs"]
mod due_kind;
#[path = "../../../rust/crates/cell/src/maintenance/pacing.rs"]
mod pacing;

#[path = "../../../rust/crates/typed-engine/src/changes/assembly_page_step.rs"]
mod assembly_page_step;
#[path = "../../../rust/crates/unit-store/src/allocation_step.rs"]
mod allocation_step;
#[path = "../../../rust/crates/cell/src/maintenance/due_commit_step.rs"]
mod due_commit_step;
#[path = "../../../rust/crates/fold-persisted/src/unread_cell_step.rs"]
mod unread_cell_step;
#[path = "../../../rust/crates/log/src/contract_step.rs"]
mod contract_step;

mod laws;

fn main() {}

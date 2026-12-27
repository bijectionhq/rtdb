#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/cell-registers/src/records/exit_limit.rs"]
mod exit_limit;
#[path = "../../../rust/crates/cell-registers/src/records/records_step.rs"]
mod records_step;
#[path = "../../../rust/crates/cell-registers/src/records/roster_step.rs"]
mod roster_step;

#[path = "../../../rust/crates/cell/src/head_access/listed_deadlines_step.rs"]
mod listed_deadlines_step;
#[path = "../../../rust/crates/lineage/src/lineage/lost_mark_step.rs"]
mod lost_mark_step;
#[path = "../../../rust/crates/log/src/scoped_head/replaced_members_step.rs"]
mod replaced_members_step;
#[path = "../../../rust/crates/writer/src/pipeline/flush/root_size_step.rs"]
mod root_size_step;
#[path = "../../../rust/crates/writer/src/root_sizes_step.rs"]
mod root_sizes_step;

mod laws;

fn main() {}

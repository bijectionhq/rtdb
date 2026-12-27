#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/cut_views_step.rs"]
mod cut_views_step;
#[path = "../../../rust/crates/cell/src/databases_step.rs"]
mod databases_step;
#[path = "../../../rust/crates/cell-registers/src/probe/probe_step.rs"]
mod probe_step;
#[path = "../../../rust/crates/log/src/restorable_floor_step.rs"]
mod restorable_floor_step;
#[path = "../../../rust/crates/writer/src/pipeline/quarantine_step.rs"]
mod quarantine_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/leave_step.rs"]
mod leave_step;

mod laws;

fn main() {}

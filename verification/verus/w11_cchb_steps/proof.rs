#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/budget/src/memory/memory_step.rs"]
mod memory_step;
#[path = "../../../rust/crates/host/src/config/config_step.rs"]
mod config_step;
#[path = "../../../rust/crates/cell/src/residency/residency_step.rs"]
mod residency_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/seats_step.rs"]
mod seats_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/terminal/terminal_step.rs"]
mod terminal_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/fork/fork_step.rs"]
mod fork_step;
#[path = "../../../rust/crates/cell-records/src/standing/standing_step.rs"]
mod standing_step;
#[path = "../../../rust/crates/cell-records/src/fences/fences_step.rs"]
mod fences_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/equivocation_step.rs"]
mod equivocation_step;
#[path = "../../../rust/crates/history/src/row_deadline/armings_step.rs"]
mod armings_step;
#[path = "../../../rust/crates/host/src/host_effects_step.rs"]
mod host_effects_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/disposal_step.rs"]
mod disposal_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/terminal/terminal_w29_step.rs"]
mod terminal_w29_step;
#[path = "../../../rust/crates/host/src/config/domain_w29_step.rs"]
mod host_domain_w29_step;
#[path = "../../../rust/crates/maintenance/src/jobs/domain/domain_w29_step.rs"]
mod domain_w29_step;

mod laws;

fn main() {}

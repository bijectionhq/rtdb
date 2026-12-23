#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/session/src/connection/attached_connection/placement_step.rs"]
mod placement_step;
#[path = "../../../rust/crates/session/src/statement/rebind_step.rs"]
mod rebind_step;
#[path = "../../../rust/crates/session/src/statement_read/arrow_step.rs"]
mod arrow_step;
#[path = "../../../rust/crates/session/src/connection/control/show_step.rs"]
mod show_step;

mod laws;

fn main() {}

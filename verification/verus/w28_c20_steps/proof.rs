#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/head_access/audience_step.rs"]
mod audience_step;
#[path = "../../../rust/crates/cell/src/head_access/floors_step.rs"]
mod floors_step;
#[path = "../../../rust/crates/host/src/config/hosted_step.rs"]
mod hosted_step;
#[path = "../../../rust/crates/host/src/control_step.rs"]
mod control_step;

mod laws;

fn main() {}

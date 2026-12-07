#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/membership/renew_step.rs"]
mod renew;

#[path = "../../../rust/crates/cell/src/membership/snapshot_step.rs"]
mod snapshot;

mod laws;
mod link_projection;

fn main() {}

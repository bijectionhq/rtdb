#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-membership/src/membership/renew_step.rs"]
mod renew;

#[path = "../../../rust/crates/cell-membership/src/membership/snapshot_step.rs"]
mod snapshot;

mod laws;
mod link_projection;

fn main() {}

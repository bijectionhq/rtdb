#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/keys/src/keyrings/leases_step.rs"]
mod leases_step;
#[path = "../../../rust/crates/maintenance/src/jobs/dispatch_step.rs"]
mod dispatch_step;
#[path = "../../../rust/crates/fold-persisted/src/sections/addresses_step.rs"]
mod addresses_step;
#[path = "../../../rust/crates/host/src/second_key_bucket_step.rs"]
mod second_key_bucket_step;
#[path = "../../../rust/crates/cell-due/src/due_runner/watch_step.rs"]
mod watch_step;

mod laws;

fn main() {}

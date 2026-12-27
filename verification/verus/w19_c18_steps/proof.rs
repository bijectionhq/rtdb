#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/keys/src/keyrings/leases_step.rs"]
mod leases_step;
#[path = "../../../rust/crates/maintenance/src/jobs/dispatch_step.rs"]
mod dispatch_step;
#[path = "../../../rust/crates/fold-persisted/src/sections/addresses_step.rs"]
mod addresses_step;
#[path = "../../../rust/crates/cell-custody/src/second_key_bucket_step.rs"]
mod second_key_bucket_step;
#[path = "../../../rust/crates/cell-custody/src/recovery_key_bucket/write_step.rs"]
mod write_step;
#[path = "../../../rust/crates/cell-due/src/due_runner/watch_step.rs"]
mod watch_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/buckets_step.rs"]
mod buckets_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/pass_step.rs"]
mod pass_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/buckets/bucket_ledger_step.rs"]
mod bucket_ledger_step;

mod laws;

fn main() {}

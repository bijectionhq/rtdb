#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/root_step.rs"]
mod root_step;
#[path = "../../../rust/crates/keys/src/family_head/erase_seal_step.rs"]
mod erase_seal_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/deadlines_step.rs"]
mod deadlines_step;
#[path = "../../../rust/crates/adapter-server/src/cell/heads/route/pool_watch/pool_feed_step.rs"]
mod pool_feed_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/sources_step.rs"]
mod sources_step;

mod laws;

fn main() {}

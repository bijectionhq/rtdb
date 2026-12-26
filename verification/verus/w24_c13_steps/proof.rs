#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/maintenance/src/compact/resolution_step.rs"]
mod resolution_step;
#[path = "../../../rust/crates/value/src/zone/offsets_step.rs"]
mod offsets_step;
#[path = "../../../rust/crates/deploy/src/providers/key_home/companion_step.rs"]
mod companion_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_demand/search.rs"]
mod search;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_demand/image.rs"]
mod image;
#[path = "../../../rust/crates/session/src/node_runtime/database_step.rs"]
mod database_step;
#[path = "../../../rust/crates/adapter-api/src/typed/owner_counter_step.rs"]
mod owner_counter_step;

mod laws;

fn main() {}

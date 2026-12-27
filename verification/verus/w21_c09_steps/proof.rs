#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/database/src/delivery/egress_step.rs"]
mod egress_step;
#[path = "../../../rust/crates/index/src/generation_step.rs"]
mod generation_step;
#[path = "../../../rust/crates/adapter-server/src/idle_owner/idle_owner_step.rs"]
mod idle_owner_step;
#[path = "../../../rust/crates/typed/src/optimizer_step.rs"]
mod optimizer_step;
#[path = "../../../rust/crates/read-tiers/src/peer_wire_step.rs"]
mod peer_cache_step;
#[path = "../../../rust/crates/cell-records/src/records/revocations_step.rs"]
mod revocations_step;

mod laws;

fn main() {}

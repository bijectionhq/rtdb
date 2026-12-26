#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/zone_peers_step.rs"]
mod zone_peers_step;
#[path = "../../../rust/crates/host/src/metrics/incidents_step.rs"]
mod incidents_step;
#[path = "../../../rust/crates/host/src/metrics/keeper_premises_step.rs"]
mod keeper_premises_step;
#[path = "../../../rust/crates/typed/src/changes/declared_key_step.rs"]
mod declared_key_step;

mod laws;

fn main() {}

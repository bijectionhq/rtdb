#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/read-tiers/src/disk_cache/lifetime_step.rs"]
mod lifetime_step;
#[path = "../../../rust/crates/cell/src/zone_peers_step.rs"]
mod zone_peers_step;
#[path = "../../../rust/crates/columnar/src/rows_only/rows_only_step.rs"]
mod rows_only_step;
#[path = "../../../rust/crates/telemetry/src/metrics/incidents_step.rs"]
mod incidents_step;
#[path = "../../../rust/crates/host/src/meters/keeper_premises_step.rs"]
mod keeper_premises_step;
#[path = "../../../rust/crates/host/src/keeper_time_step.rs"]
mod keeper_time_step;
#[path = "../../../rust/crates/query/src/erase/dated_work/earliest_end.rs"]
mod earliest_end;

mod laws;

fn main() {}

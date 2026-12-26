#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/zone_peers_step.rs"]
mod zone_peers_step;
#[path = "../../../rust/crates/columnar/src/rows_only/rows_only_step.rs"]
mod rows_only_step;
#[path = "../../../rust/crates/host/src/metrics/incidents_step.rs"]
mod incidents_step;
#[path = "../../../rust/crates/host/src/metrics/keeper_premises_step.rs"]
mod keeper_premises_step;
#[path = "../../../rust/crates/typed/src/changes/declared_key_step.rs"]
mod declared_key_step;
#[path = "../../../rust/crates/typed/src/erase/dated_work/earliest_end.rs"]
mod earliest_end;

mod laws;

fn main() {}

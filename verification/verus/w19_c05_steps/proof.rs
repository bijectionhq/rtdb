#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/columnar/src/arguments/arguments_step.rs"]
mod arguments_step;
#[path = "../../../rust/crates/host/src/handle/handle_step.rs"]
mod handle_step;
#[path = "../../../rust/crates/adapter-api/src/status/anomaly/anomaly_step.rs"]
mod anomaly_step;
#[path = "../../../rust/crates/erasure/src/passes/collector/collector_step.rs"]
mod collector_step;

#[path = "../../../rust/crates/typed/src/place_census/place_census_step.rs"]
mod place_census_step;

mod laws;

fn main() {}

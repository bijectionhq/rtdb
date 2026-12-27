#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-feeds/src/feeds/feed/change_step.rs"]
mod change_step;
#[path = "../../../rust/crates/flight-sql/src/upload_step.rs"]
mod upload_step;
#[path = "../../../rust/crates/telemetry/src/metrics/rollover_step.rs"]
mod rollover_step;
#[path = "../../../rust/crates/typed-model/src/summary_witness/witness_step.rs"]
mod witness_step;
#[path = "../../../rust/crates/catalog/src/unit_set_step.rs"]
mod unit_set_step;
#[path = "../../../rust/crates/query/src/side_indexes_step.rs"]
mod side_indexes_step;

mod laws;

fn main() {}

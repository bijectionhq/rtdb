#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/seat_step.rs"]
mod seat_step;
#[path = "../../../rust/crates/columnar/src/values_funded/values_funded_step.rs"]
mod values_funded_step;
#[path = "../../../rust/crates/telemetry/src/metric_export/cloudwatch_step.rs"]
mod cloudwatch_step;
#[path = "../../../rust/crates/host/src/meters/key_home_step.rs"]
mod key_home_step;
#[path = "../../../rust/crates/typed-memory/src/memory/reads_step.rs"]
mod reads_step;
#[path = "../../../rust/crates/typed-model/src/errors_step.rs"]
mod errors_step;

mod laws;

fn main() {}

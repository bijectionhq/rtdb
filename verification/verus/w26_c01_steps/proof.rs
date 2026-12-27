#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/census/live_step.rs"]
mod live_step;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/root_evidence.rs"]
mod root_evidence;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/staged_selection_step.rs"]
mod staged_selection_step;
#[path = "../../../rust/crates/telemetry/src/metrics/carry_step.rs"]
mod carry_step;
#[path = "../../../rust/crates/telemetry/src/metrics/counter_step.rs"]
mod counter_step;
#[path = "../../../rust/crates/telemetry/src/metrics/read_step.rs"]
mod read_step;
#[path = "../../../rust/crates/telemetry/src/metrics/rollover_step.rs"]
mod rollover_step;
#[path = "../../../rust/crates/telemetry/src/metrics/sample_step.rs"]
mod sample_step;
#[path = "../../../rust/crates/telemetry/src/metrics/turn_step.rs"]
mod turn_step;
#[path = "../../../rust/crates/query-operators/src/batches_step.rs"]
mod batches_step;
#[path = "../../../rust/crates/query-operators/src/batch_shape.rs"]
mod batch_shape;
#[path = "../../../rust/crates/query-operators/src/result/funding.rs"]
mod funding;
#[path = "../../../rust/crates/query-operators/src/record_step.rs"]
mod record_step;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/value/src/epoch_timestamp_step.rs"]
mod epoch_timestamp_step;

mod laws;

fn main() {}

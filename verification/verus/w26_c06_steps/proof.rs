#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/prefetch_step.rs"]
mod prefetch_step;
#[path = "../../../rust/crates/pg-codec/src/binary_step.rs"]
mod binary_step;
#[path = "../../../rust/crates/eval/src/selection_step.rs"]
mod selection_step;
#[path = "../../../rust/crates/telemetry/src/metric_export/otlp/ledger_step.rs"]
mod ledger_step;
#[path = "../../../rust/crates/typed-model/src/submit/ordinal_step.rs"]
mod ordinal_step;
#[path = "../../../rust/crates/telemetry/src/metric_export/otlp/otlp_step.rs"]
mod otlp_step;

#[path = "../../../rust/crates/session/src/inputs/input_step.rs"]
mod input_step;

mod laws;

fn main() {}

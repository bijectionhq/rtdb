#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/telemetry/src/metric_export/otlp/kind_step.rs"]
mod kind_step;
#[path = "../../../rust/crates/unit-store/src/artefact_io/staging_step.rs"]
mod staging_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/telemetry/src/otlp_step.rs"]
mod otlp_step;
#[path = "../../../rust/crates/tx/src/ended_label_step.rs"]
mod ended_label_step;
#[path = "../../../rust/crates/tx/src/transact/removed_label_step.rs"]
mod removed_label_step;

mod laws;

fn main() {}

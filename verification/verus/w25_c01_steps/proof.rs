#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/head_access/fired_databases_step.rs"]
mod fired_databases_step;
#[path = "../../../rust/crates/fold-persisted/src/expiry_entries_step.rs"]
mod expiry_entries_step;
#[path = "../../../rust/crates/fold-persisted/src/history/principal_revocations_step.rs"]
mod principal_revocations_step;
#[path = "../../../rust/crates/telemetry/src/metrics/carry_step.rs"]
mod carry_step;
#[path = "../../../rust/crates/telemetry/src/metrics/counter_step.rs"]
mod counter_step;
#[path = "../../../rust/crates/telemetry/src/metrics/rollover_step.rs"]
mod rollover_step;
#[path = "../../../rust/crates/telemetry/src/metrics/sample_step.rs"]
mod sample_step;
#[path = "../../../rust/crates/telemetry/src/metrics/turn_step.rs"]
mod turn_step;
#[path = "../../../rust/crates/typed-memory/src/memory/clock_step.rs"]
mod clock_step;
#[path = "../../../rust/crates/typed-memory/src/memory/control_step.rs"]
mod control_step;
#[path = "../../../rust/crates/typed-engine/src/judge/removals.rs"]
mod removals;

mod laws;

fn main() {}

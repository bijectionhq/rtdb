#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/flight-sql/src/metadata/metadata_step.rs"]
mod metadata_step;
#[path = "../../../rust/crates/fold-persisted/src/history/pins/register_step.rs"]
mod register_step;
#[path = "../../../rust/crates/value/src/lapse/clock_step.rs"]
mod clock_step;
#[path = "../../../rust/crates/writer/src/pipeline/restore/port_step.rs"]
mod port_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/walks/walk_step.rs"]
mod walk_step;

mod laws;

fn main() {}

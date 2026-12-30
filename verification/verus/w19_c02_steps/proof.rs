#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/verbs/directory/directory_step.rs"]
mod directory_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/floors/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/flight-sql/src/metadata/metadata_step.rs"]
mod metadata_step;
#[path = "../../../rust/crates/fold-persisted/src/history/pins/register_step.rs"]
mod register_step;
#[path = "../../../rust/crates/domain/src/lapse/clock_step.rs"]
mod clock_step;
#[path = "../../../rust/crates/clock/src/held_step.rs"]
mod held_step;
#[path = "../../../rust/crates/writer/src/restore_plan/port_step.rs"]
mod port_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/walks/walk_step.rs"]
mod walk_step;

mod laws;

fn main() {}

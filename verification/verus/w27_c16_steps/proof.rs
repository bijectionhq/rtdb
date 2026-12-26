#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/score_step.rs"]
mod score_step;
#[path = "../../../rust/crates/text/src/score/tally_step.rs"]
mod tally_step;
#[path = "../../../rust/crates/reclaim/src/kernel_step.rs"]
mod kernel_step;
#[path = "../../../rust/crates/flight-sql/src/server_step.rs"]
mod server_step;
#[path = "../../../rust/crates/text/src/score/document_step.rs"]
mod document_step;
#[path = "../../../rust/crates/cell/src/peer/keeper_probes_step.rs"]
mod keeper_probes_step;
#[path = "../../../rust/crates/domain/src/cell_bound_step.rs"]
mod cell_bound_step;
#[path = "../../../rust/crates/maintenance/src/jobs/removal_pace_step.rs"]
mod removal_pace_step;
#[path = "../../../rust/crates/reclaim/src/admission_step.rs"]
mod admission_step;

mod laws;

fn main() {}

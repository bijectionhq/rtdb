#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/carriers/carriers_step.rs"]
mod carriers_step;
#[path = "../../../rust/crates/format/src/log_record/record_step.rs"]
mod record_step;
#[path = "../../../rust/crates/value/src/coord/coord_step.rs"]
mod coord_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/clock_bounds/clock_bounds_step.rs"]
mod clock_bounds_step;

mod laws;

fn main() {}

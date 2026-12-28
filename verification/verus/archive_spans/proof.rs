#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/maintenance/src/compact/archive_step.rs"]
mod archive_step;
#[path = "../../../rust/crates/maintenance/src/compact/cold_tier_step.rs"]
mod cold_tier_step;

mod laws;

fn main() {}

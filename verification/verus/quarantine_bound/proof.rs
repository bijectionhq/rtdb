#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/quarantine/bound.rs"]
mod writer_bound;

#[path = "../../../rust/crates/cell/src/lifecycle/seats/quarantine_step.rs"]
mod quarantine_step;

mod laws;

fn main() {}

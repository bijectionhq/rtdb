#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/quarantine_bound.rs"]
mod cell_bound;

#[path = "../../../rust/crates/writer/src/pipeline/quarantine/bound.rs"]
mod writer_bound;

#[path = "../../../rust/crates/cell/src/lifecycle/dispute.rs"]
mod dispute;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/writer/submission/intake_step.rs"]
mod intake_step;

#[path = "../../../rust/crates/writer/src/pipeline/writer/decisions/resolution_step.rs"]
mod resolution_step;

#[path = "../../../rust/crates/writer/src/pipeline/flush/publication_step.rs"]
mod publication_step;

fn main() {}

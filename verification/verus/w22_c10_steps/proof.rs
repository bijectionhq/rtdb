#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/columnar/src/documents/canonical_step.rs"]
mod canonical_step;
#[path = "../../../rust/crates/index/src/coverage_step.rs"]
mod coverage_step;
#[path = "../../../rust/crates/tx/src/typed/placer_step.rs"]
mod placer_step;

mod laws;

fn main() {}

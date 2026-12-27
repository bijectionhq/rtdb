#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/generation_floor_step.rs"]
mod generation_floor_step;
#[path = "../../../rust/crates/pg-codec/src/text/column_step.rs"]
mod column_step;
#[path = "../../../rust/crates/gc/src/coverage_step.rs"]
mod coverage_step;

mod laws;

fn main() {}

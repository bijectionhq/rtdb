#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/affine_step.rs"]
mod affine_step;
#[path = "../../../rust/crates/host/src/metrics/awaited_births_step.rs"]
mod awaited_births_step;
#[path = "../../../rust/crates/catalog/src/io/derived_step.rs"]
mod derived_step;
#[path = "../../../rust/crates/typed-memory/src/memory/memory_step.rs"]
mod memory_step;
#[path = "../../../rust/crates/typed-memory/src/memory/points_step.rs"]
mod points_step;

mod laws;

fn main() {}

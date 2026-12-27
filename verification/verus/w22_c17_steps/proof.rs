#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/generation_floor_step.rs"]
mod generation_floor_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/purge_step.rs"]
mod purge_step;
#[path = "../../../rust/crates/pg-codec/src/text/column_step.rs"]
mod column_step;
#[path = "../../../rust/crates/attachment/src/timer/name_step.rs"]
mod name_step;
#[path = "../../../rust/crates/cell/src/keeper_releases_step.rs"]
mod keeper_releases_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/coverage_step.rs"]
mod coverage_step;

mod laws;

fn main() {}

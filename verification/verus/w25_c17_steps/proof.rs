#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/blob/src/profile_step.rs"]
mod profile_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/movement_step.rs"]
mod movement_step;
#[path = "../../../rust/crates/lang/src/env_step.rs"]
mod env_step;
#[path = "../../../rust/crates/maintenance/src/derived_lane_step.rs"]
mod derived_lane_step;
#[path = "../../../rust/crates/writer/src/pipeline/erasure/adoption_step.rs"]
mod adoption_step;
#[path = "../../../rust/crates/xtql/src/literal_step.rs"]
mod literal_step;

mod laws;

fn main() {}

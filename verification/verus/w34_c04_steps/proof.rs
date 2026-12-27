#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/database/src/serving/observations/observations_step.rs"]
mod observations_step;
#[path = "../../../rust/crates/cell/src/pool_reads/family/family_w34_step.rs"]
mod family_w34_step;
#[path = "../../../rust/crates/writer/src/pipeline/replay/replay_w34_step.rs"]
mod replay_w34_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/columnar/src/raw_cell_step.rs"]
mod raw_cell_step;
#[path = "../../../rust/crates/index/src/total_step.rs"]
mod total_step;
#[path = "../../../rust/crates/typed/src/erase/binding/verdict_step.rs"]
mod verdict_step;
#[path = "../../../rust/crates/cell/src/agent/pool_acts_step.rs"]
mod pool_acts_step;
#[path = "../../../rust/crates/host/src/metrics/processor_step.rs"]
mod processor_step;

mod laws;

fn main() {}

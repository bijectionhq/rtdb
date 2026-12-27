#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/operation_space_step.rs"]
mod operation_space_step;
#[path = "../../../rust/crates/geometry/src/operations_step.rs"]
mod operations_step;
#[path = "../../../rust/crates/columnar/src/raw_cell_step.rs"]
mod raw_cell_step;
#[path = "../../../rust/crates/index/src/total_step.rs"]
mod total_step;
#[path = "../../../rust/crates/typed-model/src/erase/binding/verdict_step.rs"]
mod verdict_step;
#[path = "../../../rust/crates/cell/src/agent/pool_acts_step.rs"]
mod pool_acts_step;
#[path = "../../../rust/crates/telemetry/src/metrics/processor_step.rs"]
mod processor_step;

mod laws;

fn main() {}

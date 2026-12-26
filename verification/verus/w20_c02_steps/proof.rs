#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/budget/src/allocation/allocation_step.rs"]
mod allocation_step;
#[path = "../../../rust/crates/columnar/src/decimal/decimal_step.rs"]
mod decimal_step;
#[path = "../../../rust/crates/fold-persisted/src/erasure/units_step.rs"]
mod units_step;
#[path = "../../../rust/crates/cell/src/control/balancer/balancer_step.rs"]
mod balancer_step;
#[path = "../../../rust/crates/cell/src/control/balancer/pressure/pressure_step.rs"]
mod pressure_step;
#[path = "../../../rust/crates/columnar/src/values_step.rs"]
mod values_step;

mod laws;

fn main() {}

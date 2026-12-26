#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/algebra/algebra_step.rs"]
mod algebra_step;
#[path = "../../../rust/crates/fold-persisted/src/read/capture/capture_step.rs"]
mod capture_step;
#[path = "../../../rust/crates/row-deadlines/src/enrollments/enrollments_step.rs"]
mod enrollments_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/barrier/barrier_step.rs"]
mod barrier_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/fold/fold_step.rs"]
mod fold_step;
#[path = "../../../rust/crates/session/src/shared_plans/shared_plans_step.rs"]
mod shared_plans_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/budget/budget_step.rs"]
mod budget_step;
#[path = "../../../rust/crates/log/src/settled_children/settled_children_step.rs"]
mod settled_children_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/compiled_step.rs"]
mod compiled_step;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/number_sum_step.rs"]
mod number_sum_step;
#[path = "../../../rust/crates/cell/src/agent/key_watch_step.rs"]
mod key_watch_step;
#[path = "../../../rust/crates/fold-persisted/src/history/group_counts_step.rs"]
mod group_counts_step;
#[path = "../../../rust/crates/lang/src/arrow_kernel_step.rs"]
mod arrow_kernel_step;
#[path = "../../../rust/crates/query-operators/src/list_step.rs"]
mod list_step;

mod laws;

fn main() {}

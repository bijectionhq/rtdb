#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/morsel_step.rs"]
mod morsel_step;
#[path = "../../../rust/crates/typed-engine/src/erase/parts_step.rs"]
mod parts_step;
#[path = "../../../rust/crates/cell/src/control/pool_kek_step.rs"]
mod pool_kek_step;
#[path = "../../../rust/crates/fold-persisted/src/history/fork_child_step.rs"]
mod fork_child_step;
#[path = "../../../rust/crates/unit-store/src/lineage/body_step.rs"]
mod body_step;
#[path = "../../../rust/crates/query-operators/src/column_table_step.rs"]
mod column_table_step;

mod laws;

fn main() {}

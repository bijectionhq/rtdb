#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/mark_step.rs"]
mod mark_step;
#[path = "../../../rust/crates/query-operators/src/sort/batches_step.rs"]
mod batches_step;
#[path = "../../../rust/crates/lang/src/string_step.rs"]
mod string_step;
#[path = "../../../rust/crates/lang/src/temporal_step.rs"]
mod temporal_step;
#[path = "../../../rust/crates/typed-model/src/changes/changes_step.rs"]
mod changes_step;
#[path = "../../../rust/crates/typed-model/src/query/ranked/ranked_step.rs"]
mod ranked_step;
#[path = "../../../rust/crates/eval/src/run/column/column_step.rs"]
mod column_step;
#[path = "../../../rust/crates/typed-memory/src/memory/predecessor_step.rs"]
mod predecessor_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/predicates/prepared/prepared_w35_step.rs"]
mod prepared_w35_step;
#[path = "../../../rust/crates/log/src/refusal/refusal_w35_step.rs"]
mod refusal_w35_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/lowering/lowering_w35_step.rs"]
mod lowering_w35_step;
#[path = "../../../rust/crates/typed-model/src/query/query_w35_step.rs"]
mod query_w35_step;
#[path = "../../../rust/crates/fold-persisted/src/obligations/disposal_step.rs"]
mod due_w35_step;

mod laws;

fn main() {}

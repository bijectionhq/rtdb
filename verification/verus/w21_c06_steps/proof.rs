#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/believed/believed_step.rs"]
mod believed_step;
#[path = "../../../rust/crates/eval/src/run/column/text/text_step.rs"]
mod text_step;
#[path = "../../../rust/crates/identity/src/local/local_step.rs"]
mod local_step;
#[path = "../../../rust/crates/typed-model/src/query/tuple_predicate/predicate_step.rs"]
mod predicate_step;
#[path = "../../../rust/crates/cell-membership/src/pool_envelope/envelope_step.rs"]
mod envelope_step;
#[path = "../../../rust/crates/query/src/execution/execution_step.rs"]
mod execution_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/exact_sum/sum_step.rs"]
mod sum_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/believed/believed_step.rs"]
mod believed_step;
#[path = "../../../rust/crates/typed/src/query/resumable/equality/equality_step.rs"]
mod equality_step;

mod laws;

fn main() {}

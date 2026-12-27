#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/query/group_limits.rs"]
mod group_limits;
#[path = "../../../rust/crates/typed-model/src/operators/query/group_page_step.rs"]
mod group_page_step;
#[path = "../../../rust/crates/typed-model/src/operators/query/whole_answer.rs"]
mod whole_answer;

mod laws;

fn main() {}

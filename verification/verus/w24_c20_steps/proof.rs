#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/memory/control_step.rs"]
mod control_step;
#[path = "../../../rust/crates/query/src/sections/read/arrow_answer_step.rs"]
mod arrow_answer_step;
#[path = "../../../rust/crates/erasure/src/settlement/missing_step.rs"]
mod missing_step;
#[path = "../../../rust/crates/eval/src/run/column/drawn_step.rs"]
mod drawn_step;
#[path = "../../../rust/crates/typed-model/src/query/section_step.rs"]
mod section_step;
#[path = "../../../rust/crates/typed-model/src/query/series_admission_step.rs"]
mod series_admission_step;

mod laws;

fn main() {}

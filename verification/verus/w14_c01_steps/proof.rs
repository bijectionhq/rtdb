#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;
#[path = "../../../rust/crates/schema/src/vector.rs"]
mod vector;

#[path = "../../../rust/crates/history/src/history_pin_bound_step.rs"]
mod history_pin_bound_step;
#[path = "../../../rust/crates/eval/src/program_step.rs"]
mod program_step;
#[path = "../../../rust/crates/fold-persisted/src/census/fold_step.rs"]
mod fold_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/images_step.rs"]
mod images_step;
#[path = "../../../rust/crates/cell/src/agent/mover_step.rs"]
mod mover_step;
#[path = "../../../rust/crates/adapter-api/src/typed/read_admission/step.rs"]
mod read_admission_step;
#[path = "../../../rust/crates/adapter-api/src/typed/answer_step.rs"]
mod answer_step;
#[path = "../../../rust/crates/read/src/distance.rs"]
mod distance;
#[path = "../../../rust/crates/read/src/query/answer_admission.rs"]
mod answer_admission;
#[path = "../../../rust/crates/read/src/query/row_admission_step.rs"]
mod row_admission_step;
#[path = "../../../rust/crates/read/src/query/staged/admission.rs"]
mod staged_admission;

mod laws;

fn main() {}

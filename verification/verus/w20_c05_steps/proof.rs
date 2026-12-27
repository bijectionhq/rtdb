#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/plan/src/physical_step.rs"]
mod physical_step;
#[path = "../../../rust/crates/adapter-services/src/admin/root_admin/operator_step.rs"]
mod operator_step;
#[path = "../../../rust/crates/adapter-services/src/verbs/acknowledge_step.rs"]
mod acknowledge_step;
#[path = "../../../rust/crates/adapter-services/src/verbs/answer_step.rs"]
mod answer_step;
#[path = "../../../rust/crates/adapter-services/src/verbs/data/reply_step.rs"]
mod reply_step;
#[path = "../../../rust/crates/eval/src/run/arrays/array_step.rs"]
mod array_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/expiry_names/expiry_step.rs"]
mod expiry_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/named_rows.rs"]
mod named_rows;
#[path = "../../../rust/crates/query/src/text_score_admission/score_step.rs"]
mod score_step;

mod laws;

fn main() {}

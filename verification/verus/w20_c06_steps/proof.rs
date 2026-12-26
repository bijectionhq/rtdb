#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/writer/submission_time_step.rs"]
mod submission_time_step;
#[path = "../../../rust/crates/query/src/context/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/flight-sql/src/messages_step.rs"]
mod messages_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/reply_step.rs"]
mod reply_step;
#[path = "../../../rust/crates/fold-persisted/src/census/register_step.rs"]
mod register_step;
#[path = "../../../rust/crates/query-operators/src/join_key/join_key_step.rs"]
mod join_key_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/typed/planning/planning_step.rs"]
mod planning_step;
#[path = "../../../rust/crates/adapter-server/src/verbs/directory/directory_step.rs"]
mod directory_step;
#[path = "../../../rust/crates/session/src/node_runtime/node_step.rs"]
mod node_step;
#[path = "../../../rust/crates/text/src/query/query_step.rs"]
mod query_step;
#[path = "../../../rust/crates/codec-derive/src/codec_step.rs"]
mod codec_step;
#[path = "../../../rust/crates/columnar/src/read_allocation/allocation_step.rs"]
mod allocation_step;

#[path = "../../../rust/crates/adapter-api/src/evidence/floors/admission_step.rs"]
mod admission_step;
mod laws;

fn main() {}

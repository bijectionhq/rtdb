#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/unit-store/src/record_payload/record_payload_step.rs"]
mod record_payload_step;
#[path = "../../../rust/crates/cell/src/peer/node/node_step.rs"]
mod node_step;
#[path = "../../../rust/crates/cell/src/head_access/logical_census/logical_census_step.rs"]
mod logical_census_step;
#[path = "../../../rust/crates/format/src/event_file/event_file_step.rs"]
mod event_file_step;
#[path = "../../../rust/crates/typed/src/read/work/work_step.rs"]
mod work_step;
#[path = "../../../rust/crates/query-operators/src/window/window_step.rs"]
mod window_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/frame-evidence/src/decision_log_w35_step.rs"]
mod decision_log_w35_step;
#[path = "../../../rust/crates/log/src/deadline/deadline_w35_step.rs"]
mod deadline_w35_step;
#[path = "../../../rust/crates/session/src/session/session_w35_step.rs"]
mod session_w35_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/adapter_resolve_w35_step.rs"]
mod adapter_resolve_w35_step;
#[path = "../../../rust/crates/typed-engine/src/seek/seek_w35_step.rs"]
mod seek_w35_step;
#[path = "../../../rust/crates/value/src/record_reader_w35_step.rs"]
mod record_reader_w35_step;

mod laws;

fn main() {}

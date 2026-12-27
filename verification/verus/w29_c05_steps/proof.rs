#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/routes/routes_w29_step.rs"]
mod routes_w29_step;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/admission/admission_w29_step.rs"]
mod admission_w29_step;
#[path = "../../../rust/crates/cell-due/src/due_runner/row_deadlines/row_deadlines_w29_step.rs"]
mod row_deadlines_w29_step;
#[path = "../../../rust/crates/typed-memory/src/memory/retention/retention_w29_step.rs"]
mod retention_w29_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_read/adapter_read_w29_step.rs"]
mod adapter_read_w29_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-due/src/due_runner/row_deadlines/row_deadlines_w31_step.rs"]
mod row_deadlines_w31_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/replay/replay_w31_step.rs"]
mod replay_w31_step;
#[path = "../../../rust/crates/trust/src/capability/capability_w31_step.rs"]
mod capability_w31_step;

mod laws;

fn main() {}

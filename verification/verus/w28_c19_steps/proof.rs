#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/catalog/src/successors_step.rs"]
mod successors_step;
#[path = "../../../rust/crates/cell/src/edge/front_step.rs"]
mod front_step;
#[path = "../../../rust/crates/cell/src/head_access/fork_attachable_step.rs"]
mod fork_attachable_step;
#[path = "../../../rust/crates/history/src/row_deadline/role.rs"]
mod role;
#[path = "../../../rust/crates/host/src/due_signing_step.rs"]
mod due_signing_step;

mod laws;

fn main() {}

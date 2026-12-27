#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/catalog/src/successors_step.rs"]
mod successors_step;
#[path = "../../../rust/crates/cell-ingress/src/front_step.rs"]
mod front_step;
#[path = "../../../rust/crates/history/src/row_deadline/role.rs"]
mod role;
#[path = "../../../rust/crates/cell-custody/src/due_signing_step.rs"]
mod due_signing_step;

mod laws;

fn main() {}

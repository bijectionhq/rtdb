#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/memory/pending_step.rs"]
mod pending_step;
#[path = "../../../rust/crates/blob/src/read_reservation_step.rs"]
mod read_reservation_step;
#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs/leaving_step.rs"]
mod leaving_step;
#[path = "../../../rust/crates/cell-membership/src/membership/control_step.rs"]
mod control_step;

#[path = "../../../rust/crates/cell/src/head_access/head_access_step.rs"]
mod head_access_step;

#[path = "../../../rust/crates/plan/src/rules_step.rs"]
mod rules_step;

mod laws;

fn main() {}

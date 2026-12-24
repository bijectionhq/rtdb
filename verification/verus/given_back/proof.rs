#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/residency/left_step.rs"]
mod left_step;
#[path = "../../../rust/crates/keys/src/keyrings/slot_users.rs"]
mod slot_users;
#[path = "../../../rust/crates/cell/src/lifecycle/started_step.rs"]
mod started_step;
mod laws;

fn main() {}

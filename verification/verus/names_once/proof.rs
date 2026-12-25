#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/plan/src/names_once.rs"]
pub mod names_once;

#[path = "../../../rust/crates/session/src/statement/join_step.rs"]
pub mod join_step;

mod laws;

fn main() {}

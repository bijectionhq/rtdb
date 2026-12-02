#![feature(proc_macro_hygiene)]

extern crate self as rtdb_fold;

#[path = "../../../rust/crates/fold/src/ack.rs"]
pub mod ack;

#[path = "../../../rust/crates/tenure/src/session_rules.rs"]
mod production;

fn main() {}

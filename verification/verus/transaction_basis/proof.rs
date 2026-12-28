#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/session/src/txn/basis.rs"]
mod basis;
#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
mod join;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/session/src/txn/undecided.rs"]
mod undecided;
#[path = "../../../rust/crates/session/src/key_births/settle_step.rs"]
mod settle_step;

mod laws;

fn main() {}

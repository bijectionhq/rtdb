#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/session/src/txn/basis.rs"]
mod basis;
#[path = "../../../rust/crates/value/src/algebra/join.rs"]
mod join;

mod laws;

fn main() {}

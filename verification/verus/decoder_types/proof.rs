#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/arrow-ipc/src/type_rules.rs"]
mod type_rules;

#[path = "../../../rust/crates/arrow-ipc/src/lib.rs"]
mod wire;

mod laws;

fn main() {}

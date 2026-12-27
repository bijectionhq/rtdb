#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/gc/src/coverage/gaps.rs"]
mod gaps;
#[path = "../../../rust/crates/gc/src/coverage/certified.rs"]
mod certified;

mod laws;

fn main() {}

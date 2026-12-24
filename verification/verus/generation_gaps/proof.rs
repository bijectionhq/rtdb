#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erasure/src/passes/collection/coverage/gaps.rs"]
mod gaps;
#[path = "../../../rust/crates/erasure/src/passes/collection/coverage/certified.rs"]
mod certified;
#[path = "../../../rust/crates/erasure/src/passes/collection/coverage/leftover.rs"]
mod leftover;

mod laws;

fn main() {}

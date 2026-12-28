#![feature(proc_macro_hygiene)]

extern crate self as rtdb_submit;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/commitment.rs"]
mod commitment;

#[path = "../../../rust/crates/tx/src/replay/decided.rs"]
mod decided;

#[path = "../../../rust/crates/tx/src/transact/stated.rs"]
mod stated;

mod laws;

fn main() {}

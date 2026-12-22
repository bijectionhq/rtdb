#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/typed/src/submit/decision/framing.rs"]
mod framing;

#[path = "../../../rust/crates/history/src/frame_header/commitment.rs"]
mod commitment;

#[path = "../../../rust/crates/tx/src/replay/decided.rs"]
mod decided;

#[path = "../../../rust/crates/tx/src/transact/stated.rs"]
mod stated;

mod laws;

fn main() {}

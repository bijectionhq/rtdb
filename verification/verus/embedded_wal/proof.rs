//! Acknowledgement requires the primary and every active mirror to be settled.
#![allow(unexpected_cfgs)]
#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/wal.rs"]
mod wal;

#[path = "../../../rust/crates/typed-memory/src/memory/control_step.rs"]
mod control_step;

mod laws;

fn main() {}

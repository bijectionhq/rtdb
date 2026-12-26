//! Acknowledgement requires the primary and every active mirror to be settled.
#![allow(unexpected_cfgs)]
#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/checkpoint/checkpoint_step.rs"]
mod checkpoint_step;

#[path = "../../../rust/crates/typed-memory/src/durable/wal.rs"]
mod wal;

#[path = "../../../rust/crates/typed-memory/src/durable/local_step.rs"]
mod local_step;

#[path = "../../../rust/crates/typed-memory/src/memory/control_step.rs"]
mod control_step;

#[path = "../../../rust/crates/typed-memory/src/memory/clock_step.rs"]
mod clock_step;

#[path = "../../../rust/crates/typed-memory/src/durable/local/family/family_step.rs"]
mod family_step;

mod laws;

fn main() {}

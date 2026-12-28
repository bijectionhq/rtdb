#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the rule and the sizes.
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/budget/limits.rs"]
pub mod budget;
#[path = "../../../rust/crates/storage-encoding/src/container_bytes.rs"]
pub mod container_bytes;
#[path = "../../../rust/crates/budget/src/memory/held.rs"]
mod held;
#[path = "../../../rust/crates/budget/src/memory/memory_step.rs"]
mod memory_step;
#[path = "../../../rust/crates/budget/src/memory/transfer.rs"]
mod transfer;
#[path = "../../../rust/crates/budget/src/memory/room.rs"]
mod room;

mod laws;

fn main() {}

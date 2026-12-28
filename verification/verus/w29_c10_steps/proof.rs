#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/tzdb_w29_step.rs"]
mod tzdb_w29_step;
#[path = "../../../rust/crates/typed-memory/src/memory/snapshot/snapshot_w29_step.rs"]
mod snapshot_w29_step;

mod laws;

fn main() {}

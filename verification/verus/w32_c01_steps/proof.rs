#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/embedded/src/capability/capability_step.rs"]
mod capability_step;
#[path = "../../../rust/crates/typed-memory/src/memory/snapshot/snapshot_w32_step.rs"]
mod snapshot_w32_step;

mod laws;

fn main() {}

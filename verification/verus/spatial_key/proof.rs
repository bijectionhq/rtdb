#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/cells/id.rs"]
pub mod cells;
#[path = "../../../rust/crates/geometry/src/spatial_key.rs"]
mod spatial_key;

mod laws;

fn main() {}

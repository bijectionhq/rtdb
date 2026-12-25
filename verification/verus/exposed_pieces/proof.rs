#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/topology/regions.rs"]
mod regions;
#[path = "../../../rust/crates/geometry/src/topology/exposed.rs"]
mod exposed;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/float.rs"]
mod float;
#[path = "../../../datum/geometry/src/regions.rs"]
mod regions;
#[path = "../../../datum/geometry/src/topology/exposed.rs"]
mod exposed;

mod laws;

fn main() {}

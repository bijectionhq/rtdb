#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/cells/id.rs"]
pub mod cell_id;
pub use cell_id::*;
#[path = "../../../datum/geometry/src/cells/curve.rs"]
pub mod cell_curve;

mod laws;

fn main() {}

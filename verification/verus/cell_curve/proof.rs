#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/cells/id.rs"]
pub mod cell_id;
pub use cell_id::*;
#[path = "../../../rust/crates/geometry/src/cells/curve.rs"]
pub mod cell_curve;

mod laws;

fn main() {}

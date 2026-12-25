#![feature(proc_macro_hygiene)]

extern crate self as rtdb_geometry;

#[path = "../../../rust/crates/geometry/src/cells/id.rs"]
pub mod cell_id;
pub mod cells { pub use crate::cell_id::*; }

#[path = "../../../rust/crates/index/src/spatial/reaching.rs"]
mod reaching;

mod laws;

fn main() {}

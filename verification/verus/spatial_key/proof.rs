#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/cells/id.rs"]
pub mod cell_id;
pub use cell_id::*;
#[path = "../../../rust/crates/geometry/src/cells/cover.rs"]
pub mod cell_cover;
pub mod cells { pub use crate::cell_id::*; }
#[path = "../../../rust/crates/geometry/src/spatial_key.rs"]
mod spatial_key;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/float.rs"]
mod float;
#[path = "../../../datum/geometry/src/cells/id.rs"]
pub mod cell_id;
pub use cell_id::*;
#[path = "../../../datum/geometry/src/cells/cover.rs"]
pub mod cell_cover;
pub mod cells { pub use crate::cell_cover::*; pub use crate::cell_id::*; }
#[path = "../../../datum/geometry/src/spatial_key.rs"]
mod spatial_key;
#[path = "../../../datum/geometry/src/predicates/predicates_step.rs"]
mod predicates;
#[path = "../../../datum/geometry/src/spatial_index/sought.rs"]
mod spatial_sought;

mod laws;

fn main() {}

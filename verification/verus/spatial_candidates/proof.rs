#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/cells/id.rs"]
pub mod cell_id;
pub use cell_id::*;
#[path = "../../../rust/crates/geometry/src/cells/cover.rs"]
pub mod cell_cover;
pub mod cells { pub use crate::cell_cover::*; pub use crate::cell_id::*; }
#[path = "../../../rust/crates/geometry/src/spatial_key.rs"]
mod spatial_key;
#[path = "../../../rust/crates/geometry/src/predicates/predicates_step.rs"]
mod predicates;
#[path = "../../../rust/crates/geometry/src/spatial_index/sought.rs"]
mod spatial_sought;

mod laws;

fn main() {}

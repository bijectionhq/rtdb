#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/live/install.rs"]
mod install;

#[path = "../../../rust/crates/storage-encoding/src/keyed.rs"]
pub mod keyed;

#[path = "../../../rust/crates/fold-persisted/src/live/relation.rs"]
mod relation;

mod laws;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
#[path = "../../../rust/crates/storage-encoding/src/algebra/fold.rs"]
pub mod algebra_fold;
pub mod algebra { pub use crate::algebra_cut as cut; pub use crate::algebra_fold as fold; }

fn main() {}

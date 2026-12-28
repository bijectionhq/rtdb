#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the cut.
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/format/src/bloom/container.rs"]
mod container;

#[path = "../../../rust/crates/format/src/bloom/run_step.rs"]
mod run_step;

#[path = "../../../rust/crates/format/src/bloom/low_values.rs"]
mod low_values;

#[path = "../../../rust/crates/format/src/bloom/place_walk.rs"]
mod place_walk;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}

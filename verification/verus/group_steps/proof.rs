#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/fold-persisted/src/history/group_counts/name_parts.rs"]
mod name_parts;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/fold-persisted/src/history/group_steps.rs"]
mod group_steps;

mod laws;

fn main() {}

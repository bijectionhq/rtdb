#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/fold-persisted/src/history/value_line.rs"]
mod value_line;

#[path = "../../../rust/crates/fold-persisted/src/history/stepped_line.rs"]
mod stepped_line;

mod laws;

fn main() {}

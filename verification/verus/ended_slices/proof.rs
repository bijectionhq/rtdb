#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/valid_coverage.rs"]
pub mod valid_coverage;

#[path = "../../../rust/crates/index/src/derive/ended.rs"]
pub mod ended;

mod laws;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}

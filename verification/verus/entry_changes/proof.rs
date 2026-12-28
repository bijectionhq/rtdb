#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/valid_coverage.rs"]
pub mod valid_coverage;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/index/src/derive/ended.rs"]
pub mod ended;
#[path = "../../../rust/crates/index/src/derive/instant.rs"]
mod instant;
#[path = "../../../rust/crates/index/src/derive/entry_changes.rs"]
mod entry_changes;

mod laws;

fn main() {}

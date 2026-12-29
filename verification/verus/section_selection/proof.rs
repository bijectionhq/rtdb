#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index-section/src/section/blocks.rs"]
mod blocks;
#[path = "../../../rust/crates/index-section/src/section/selection.rs"]
mod selection;

mod laws;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}

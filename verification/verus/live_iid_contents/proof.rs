#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/row_address.rs"]
mod production;

mod contents;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}

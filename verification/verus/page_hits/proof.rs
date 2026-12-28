#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::{algebra_cut as cut, algebra_heap as heap}; }

#[path = "../../../rust/crates/query-operators/src/first_rows.rs"]
pub mod first_rows;

#[path = "../../../rust/crates/query-operators/src/page_hits.rs"]
mod page_hits;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::{algebra_cut as cut, algebra_heap as heap}; }

#[path = "../../../rust/crates/typed-engine/src/read/first_rows.rs"]
pub mod first_rows;
pub mod read { pub use crate::first_rows; }

#[path = "../../../rust/crates/typed-engine/src/query/ranked/page_hits.rs"]
mod page_hits;

fn main() {}

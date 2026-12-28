#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/maintenance/src/merge/row_heap.rs"]
mod production;

mod laws;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/storage-encoding/src/time/row_rank.rs"]
pub mod version_rank;
pub mod time { pub use crate::version_rank as row_rank; }

fn main() {}

#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the heap and the order of versions.
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::{algebra_cut as cut, algebra_heap as heap}; }

#[path = "../../../rust/crates/storage-encoding/src/time/row_rank.rs"]
pub mod version_rank;
pub mod time {
    pub use crate::version_rank as row_rank;

    /// Carried and never read here.
    #[derive(Clone, Copy)]
    pub struct EventHeader { pub commit_position: u32 }
}

#[path = "../../../rust/crates/query-scan/src/row_heads.rs"]
mod row_heads;
#[path = "../../../rust/crates/query-scan/src/source_step.rs"]
mod source_step;

mod laws;

fn main() {}

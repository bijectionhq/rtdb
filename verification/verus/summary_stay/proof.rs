#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_index;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }
#[path = "../../../rust/crates/index-section/src/section/blocks.rs"]
mod blocks;
#[path = "../../../rust/crates/index-section/src/section/clock.rs"]
mod clock;

/// A slice of valid time, as `rtdb_index::section` declares it.
mod slice {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub struct ValidSlice { pub from: i64, pub to: i64 }
    }
}
pub mod section { pub use crate::{clock::clock_at_valid_boundary, slice::ValidSlice}; }

#[path = "../../../rust/crates/index-witness/src/witness/summary_stay.rs"]
mod summary_stay;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_reclaim_ledger;

use vstd::prelude::*;

/// The index and writer inspect only the physical position.
pub mod coord {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub struct Lsn(pub u64);
    }
}

// The index and segment_collection both require the archive's coverage checks.
#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive/kept.rs"]
mod kept;
pub mod seal_archive {
    pub use crate::kept::PackRange;
}
#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/archive_prefix.rs"]
mod archive_prefix;
#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive/index_step.rs"]
mod index_step;

mod laws;

fn main() {}

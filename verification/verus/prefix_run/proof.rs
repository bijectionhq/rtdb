#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_reclaim_ledger;

pub mod coord {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub struct Lsn(pub u64);
    }
}

#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive/kept.rs"]
mod kept;
pub mod seal_archive {
    pub use crate::kept::PackRange;
}
#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/archive_prefix.rs"]
mod archive_prefix;

mod laws;

fn main() {}

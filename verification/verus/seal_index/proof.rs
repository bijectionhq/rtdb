#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;

use vstd::prelude::*;

/// The declaration that both files read. They look into its position alone.
verus! {
#[derive(Clone, Copy)]
pub struct Lsn(pub u64);
}

// The area `segment_collection` verifies this one.
#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive/kept.rs"]
mod kept;
#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive/index_step.rs"]
mod index_step;

mod laws;

fn main() {}

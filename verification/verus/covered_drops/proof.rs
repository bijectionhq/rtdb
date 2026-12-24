#![feature(proc_macro_hygiene)]

extern crate self as rtdb_log;
extern crate self as rtdb_reclaim_ledger;

/// No checked function looks into a deadline. The caller's clock judges it.
#[derive(Clone, Copy)]
pub struct WitnessedDeadline(i64);

// The areas `reclaim_kernel` and `log_extent` verify these three.
#[path = "../../../rust/crates/reclaim-ledger/src/collection/retirement.rs"]
mod retirement;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/frontier.rs"]
mod frontier;
#[path = "../../../rust/crates/erasure/src/passes/erasure/extent.rs"]
mod extent;

pub mod collection {
    pub use crate::retirement::SegmentRetirementState;
    pub type SegmentRetirement = crate::retirement::Row<crate::WitnessedDeadline>;
}

#[path = "../../../rust/crates/erasure/src/passes/erasure/drops.rs"]
mod drops;

mod laws;

fn main() {}

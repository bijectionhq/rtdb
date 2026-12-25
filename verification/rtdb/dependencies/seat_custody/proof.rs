#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;

// Logkeeper's own positions, from the pin that production and the proofs share.
mod positions;
mod segment_order;
pub use positions::{Lsn, SegmentId};

#[path = "../../../../rust/crates/log/src/seat/claims.rs"]
mod claims;
#[path = "../../../../rust/crates/log/src/held_votes/ledger.rs"]
mod ledger;
#[path = "../../../../rust/crates/log/src/held_votes/quorum_step.rs"]
mod quorum_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

// The production history-floor wrapper uses rtdb_value::coord::HistoryFloor.
// The mounted predicate is primitive-only under verus_keep_ghost.
#[path = "../../../rust/crates/reclaim/src/history.rs"]
mod production;

#[path = "../../../rust/crates/reclaim-ledger/src/collection/frontier.rs"]
mod frontier;

#[path = "../../../rust/crates/reclaim-ledger/src/collection/retirement.rs"]
mod retirement;

#[path = "../../../rust/crates/reclaim-ledger/src/collection/release.rs"]
mod release;

#[path = "../../../rust/crates/s3/src/version_step.rs"]
mod provider_version;

mod laws;
mod provider_laws;

fn main() {}

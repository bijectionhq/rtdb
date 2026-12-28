#![feature(proc_macro_hygiene)]

// The production history-floor wrapper uses rtdb_storage_encoding::coord::HistoryFloor.
// The mounted predicate is primitive-only under verus_keep_ghost.
#[path = "../../../rust/crates/reclaim/src/history.rs"]
mod production;

mod laws;

fn main() {}

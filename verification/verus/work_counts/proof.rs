#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the saturated sum.
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/counter.rs"]
pub mod counter;
#[path = "../../../rust/crates/query-scan/src/scan_counts.rs"]
pub mod scan_counts;
#[path = "../../../rust/crates/query/src/operators/join_spill/replay_stats.rs"]
pub mod replay_stats;

fn main() {}

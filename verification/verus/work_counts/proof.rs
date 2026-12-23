#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-scan/src/scan_counts.rs"]
pub mod scan_counts;
#[path = "../../../rust/crates/query-operators/src/join_spill/replay_stats.rs"]
pub mod replay_stats;

fn main() {}

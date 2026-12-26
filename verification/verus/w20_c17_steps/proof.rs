#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/parquet/parquet_step.rs"]
mod parquet_step;
#[path = "../../../rust/crates/query-scan/src/candidates_step.rs"]
mod candidates_step;
#[path = "../../../rust/crates/lang/src/aggregate_step.rs"]
mod aggregate_step;
#[path = "../../../rust/crates/reclaim/src/removal_step.rs"]
mod removal_step;
#[path = "../../../rust/crates/identity/src/key_step.rs"]
mod key_step;
#[path = "../../../rust/crates/keys/src/pool_lineage_step.rs"]
mod pool_lineage_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/read/src/spatial/spatial_step.rs"]
mod spatial_step;
#[path = "../../../rust/crates/query/src/judge/bounds/bounds_step.rs"]
mod bounds_step;
#[path = "../../../rust/crates/query/src/operators/group_table_step.rs"]
mod group_table_step;
#[path = "../../../rust/crates/query/src/operators/reduction_step.rs"]
mod reduction_step;
#[path = "../../../rust/crates/query/src/operators/vectorized_agg_step.rs"]
mod vectorized_agg_step;
#[path = "../../../rust/crates/query-scan/src/partition_step.rs"]
mod partition_step;

mod laws;

fn main() {}

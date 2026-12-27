#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/query/spatial/spatial_step.rs"]
mod spatial_step;
#[path = "../../../rust/crates/typed-model/src/operators/query/equijoin/equijoin_step.rs"]
mod equijoin_step;
#[path = "../../../rust/crates/typed-engine/src/judge/bounds/bounds_step.rs"]
mod bounds_step;
#[path = "../../../rust/crates/query-operators/src/group_table_step.rs"]
mod group_table_step;
#[path = "../../../rust/crates/query-operators/src/reduction_step.rs"]
mod reduction_step;
#[path = "../../../rust/crates/query-operators/src/vectorized_agg_step.rs"]
mod vectorized_agg_step;
#[path = "../../../rust/crates/query-scan/src/partition_step.rs"]
mod partition_step;

mod laws;

fn main() {}

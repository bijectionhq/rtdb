#![feature(proc_macro_hygiene)]

extern crate self as rtdb_lang;

#[path = "../../../rust/crates/lang/src/scalar_id.rs"]
pub mod scalar_id;
#[path = "../../../rust/crates/lang/src/call_id.rs"]
pub mod call_id;
pub use call_id::AggregateId;

#[path = "../../../rust/crates/query/src/operators/aggregate/aggregate_step.rs"]
mod aggregate_step;
#[path = "../../../rust/crates/query/src/operators/join_filters/join_filters_step.rs"]
mod join_filters_step;
#[path = "../../../rust/crates/query/src/analysis/analysis_step.rs"]
mod analysis_step;
#[path = "../../../rust/crates/query/src/catalog_relation/catalog_relation_step.rs"]
mod catalog_relation_step;
#[path = "../../../rust/crates/storage-encoding/src/logical/logical_step.rs"]
mod logical_step;
#[path = "../../../rust/crates/storage-encoding/src/temporal_text/interval_step.rs"]
mod interval_step;
#[path = "../../../rust/crates/storage-encoding/src/temporal_text/temporal_text_step.rs"]
mod temporal_text_step;

mod laws;

fn main() {}

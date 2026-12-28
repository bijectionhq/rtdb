#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/certificate/certificate_step.rs"]
mod certificate_step;
#[path = "../../../rust/crates/query-operators/src/vectorized_filter/vectorized_filter_step.rs"]
mod vectorized_filter_step;
#[path = "../../../rust/crates/maintenance/src/merge/merge_step.rs"]
mod merge_step;
#[path = "../../../rust/crates/storage-encoding/src/sql_time/sql_time_step.rs"]
mod sql_time_step;
#[path = "../../../rust/crates/host/src/process/process_step.rs"]
mod process_step;
#[path = "../../../rust/crates/sql-syntax/src/parser/query/query_step.rs"]
mod query_step;

mod laws;

fn main() {}

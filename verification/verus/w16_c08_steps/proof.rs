#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/unread/unread_step.rs"]
mod unread_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/witness/witness_step.rs"]
mod witness_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/census_pages_step.rs"]
mod census_pages_step;
#[path = "../../../rust/crates/pg-codec/src/output/arrow/arrow_step.rs"]
mod arrow_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/collection_step.rs"]
mod collection_step;
#[path = "../../../rust/crates/telemetry/src/metrics/trace/trace_step.rs"]
mod trace_step;

mod laws;

fn main() {}

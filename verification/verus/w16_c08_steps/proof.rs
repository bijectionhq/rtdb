#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/witness/witness_step.rs"]
mod witness_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/census_pages_step.rs"]
mod census_pages_step;
#[path = "../../../rust/crates/pgwire/src/codec/output/arrow/arrow_step.rs"]
mod arrow_step;
#[path = "../../../rust/crates/gc/src/collection_step.rs"]
mod collection_step;
#[path = "../../../rust/crates/telemetry/src/metrics/trace/trace_step.rs"]
mod trace_step;

mod laws;

fn main() {}

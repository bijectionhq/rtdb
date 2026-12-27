#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/footprint/footprint_step.rs"]
mod footprint_step;
#[path = "../../../rust/crates/adapter-feeds/src/ordered_reads/ordered_reads_step.rs"]
mod ordered_reads_step;
#[path = "../../../rust/crates/sql-indexes/src/common/common_step.rs"]
mod common_step;
#[path = "../../../rust/crates/cell-registers/src/records/principal_receipt_births/births_step.rs"]
mod births_step;
#[path = "../../../rust/crates/telemetry/src/metrics/histogram/histogram_step.rs"]
mod histogram_step;
#[path = "../../../rust/crates/cell/src/control/balancer/balancer_step.rs"]
mod balancer_step;

mod laws;

fn main() {}

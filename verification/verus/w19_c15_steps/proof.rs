#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/parquet/write_step.rs"]
mod write_step;
#[path = "../../../rust/crates/query-operators/src/batches_step.rs"]
mod batches_step;
#[path = "../../../rust/crates/database/src/delivery_step.rs"]
mod delivery_step;
#[path = "../../../rust/crates/deploy/src/providers/evidence_step.rs"]
mod evidence_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/numeric/numeric_step.rs"]
mod numeric_step;
#[path = "../../../rust/crates/query/src/operators/hash_spill/hash_spill_step.rs"]
mod hash_spill_step;
#[path = "../../../rust/crates/fold-persisted/src/history/staging/staging_step.rs"]
mod staging_step;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/retained/retained_step.rs"]
mod retained_step;
#[path = "../../../rust/crates/sql/src/subquery/subquery_step.rs"]
mod subquery_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/duty_step.rs"]
mod duty_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/submission/intake_step.rs"]
mod intake_step;

mod laws;

fn main() {}

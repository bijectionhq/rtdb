#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/plan/src/backfill_span.rs"]
mod backfill_span;
#[path = "../../../rust/crates/plan/src/binary_op.rs"]
mod binary_op;
#[path = "../../../rust/crates/plan/src/backfill/backfill_step.rs"]
mod backfill_step;

#[path = "../../../rust/crates/columnar/src/arguments_step.rs"]
mod arguments_step;
#[path = "../../../rust/crates/host/src/handle/handle_step.rs"]
mod handle_step;
#[path = "../../../rust/crates/adapter-api/src/status/anomaly/anomaly_step.rs"]
mod anomaly_step;
#[path = "../../../rust/crates/adapter-api/src/founder/step.rs"]
mod founder_step;
#[path = "../../../rust/crates/adapter-api/src/status/verdict/step.rs"]
mod verdict_step;
#[path = "../../../rust/crates/adapter-api/src/status/admission/step.rs"]
mod status_admission;
#[path = "../../../rust/crates/erasure/src/passes/collector/collector_step.rs"]
mod collector_step;

#[path = "../../../rust/crates/typed/src/place_census/place_census_step.rs"]
mod place_census_step;
#[path = "../../../rust/crates/database/src/place_census/hosted.rs"]
mod hosted;

mod laws;

fn main() {}

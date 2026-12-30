#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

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
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
pub mod error {
    pub use crate::kind::{Kind, RouteRefusal};
    pub use crate::public;
}

#[path = "../../../rust/crates/adapter-api/src/status/anomaly/anomaly_step.rs"]
mod anomaly_step;
#[path = "../../../rust/crates/adapter-api/src/founder/step.rs"]
mod founder_step;
#[path = "../../../rust/crates/adapter-api/src/status/verdict/step.rs"]
mod verdict_step;
#[path = "../../../rust/crates/adapter-api/src/status/admission/step.rs"]
mod status_admission;
#[path = "../../../rust/crates/gc/src/collector_step.rs"]
mod collector_step;


mod laws;

fn main() {}

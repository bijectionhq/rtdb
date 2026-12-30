#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/adapter-services/src/protocol/verb/table.rs"]
mod table;
mod protocol { pub use crate::table::Verb; }
#[path = "../../../rust/crates/adapter-services/src/protocol/verb/ingress_step.rs"]
mod ingress_step;
#[path = "../../../rust/crates/cell-ingress/src/pool_connections_step.rs"]
mod pool_connections_step;

#[path = "../../../rust/crates/query/src/operators/runtime_schema/schema_step.rs"]
mod schema_step;
#[path = "../../../rust/crates/cell-registers/src/records/ended/ended_step.rs"]
mod ended_step;
#[path = "../../../rust/crates/identity/src/certificate/certificate_step.rs"]
mod certificate_step;
#[path = "../../../rust/crates/tx-derive/src/record_effect/effect_step.rs"]
mod effect_step;
#[path = "../../../rust/crates/deploy/src/providers/recovery/loss_step.rs"]
mod loss_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/id/place.rs"]
mod place;
mod id { pub use crate::place::Place; }
#[path = "../../../rust/crates/domain/src/cell/number.rs"]
mod number;
#[path = "../../../rust/crates/domain/src/cell/routing.rs"]
mod routing;
#[path = "../../../rust/crates/domain/src/cell_step.rs"]
mod cell_step;
#[path = "../../../rust/crates/effects/src/certificate_end_step.rs"]
mod certificate_end_step;
#[path = "../../../rust/crates/cell/src/peer/served_claims_step.rs"]
mod served_claims_step;
#[path = "../../../rust/crates/geometry/src/predicates/operation_step.rs"]
mod operation_step;
#[path = "../../../rust/crates/reclaim-ledger/src/segment_description_step.rs"]
mod segment_description_step;
#[path = "../../../rust/crates/catalog/src/derived/entity_history_step.rs"]
mod entity_history_step;

mod laws;

fn main() {}

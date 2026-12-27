#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/domain/src/claim/footprint/limits.rs"]
mod limits;
#[path = "../../../rust/crates/domain/src/claim/claim_step.rs"]
mod claim_step;
#[path = "../../../rust/crates/domain/src/claim/footprint/range.rs"]
mod range;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/reads_step.rs"]
mod reads_step;
#[path = "../../../rust/crates/index/src/zone_map_step.rs"]
mod zone_map_step;
#[path = "../../../rust/crates/pg-codec/src/errors_step.rs"]
mod errors_step;
#[path = "../../../rust/crates/writer-retention/src/parked_floor_step.rs"]
mod parked_floor_step;

mod laws;

fn main() {}

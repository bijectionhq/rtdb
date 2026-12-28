#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;
pub mod logical { pub use crate::time_unit::TimeUnit; }

#[path = "../../../rust/crates/lang/src/date_shift.rs"]
mod date_shift;
#[path = "../../../rust/crates/lang/src/places.rs"]
mod places;
#[path = "../../../rust/crates/lang/src/series_members.rs"]
mod series_members;
#[path = "../../../rust/crates/lang/src/series_step.rs"]
mod series_step;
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

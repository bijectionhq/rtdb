#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;
#[path = "../../../rust/crates/schema/src/vector.rs"]
mod vector;

extern crate self as rtdb_value;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
mod time_unit;
pub mod logical { pub use crate::time_unit::TimeUnit; }
#[path = "../../../rust/crates/fold-persisted/src/persisted/batch_times/asked.rs"]
mod asked;

#[path = "../../../rust/crates/read/src/distance.rs"]
mod distance;
#[path = "../../../rust/crates/read/src/query/answer_admission.rs"]
mod admission;
#[path = "../../../rust/crates/index/src/encoding_step.rs"]
mod encoding_step;
#[path = "../../../rust/crates/query/src/point_read/entity_history_step.rs"]
mod entity_history_step;
#[path = "../../../rust/crates/cell-membership/src/rank_step.rs"]
mod rank_step;
#[path = "../../../rust/crates/read/src/query/spatial_join/spatial_join_step.rs"]
mod spatial_join_step;
#[path = "../../../rust/crates/writer/src/token_keys_step.rs"]
mod token_keys_step;

mod laws;

fn main() {}

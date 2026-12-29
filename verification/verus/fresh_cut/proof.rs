#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::{Lsn, WriterEpoch}, database::Version};
}

#[path = "../../../rust/crates/writer/src/log_end.rs"]
mod log_end;
#[path = "../../../rust/crates/writer/src/pipeline/fresh/confirm_step.rs"]
pub mod confirm_step;

#[path = "../../../rust/crates/database/src/view_cache/turns.rs"]
pub mod turns;

mod laws;

fn main() {}

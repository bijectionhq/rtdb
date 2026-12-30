#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::{database::Version, line::{Lsn, WriterEpoch}}; }

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../rust/crates/fold-persisted/src/snapshot/read_caps.rs"]
mod read_caps;

#[path = "../../../rust/crates/fold-persisted/src/read/floor_step.rs"]
mod floor_step;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/seek/asked.rs"]
mod asked;

mod laws;

fn main() {}

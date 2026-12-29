#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_domain;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::{database::Version, line::{Lsn, WriterEpoch}}; }
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/domain/src/cut_selection.rs"]
pub mod cut_selection;

#[path = "../../../rust/crates/storage-encoding/src/restore_interval.rs"]
pub mod interval;
pub mod basis { pub use crate::interval::RestoreLink; }
#[path = "../../../rust/crates/history/src/basis/selection.rs"]
mod selection;

#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/floor_step.rs"]
mod time_floor;
#[path = "../../../rust/crates/writer-retention/src/retention/floor_step.rs"]
mod version_floor;

mod laws;

fn main() {}

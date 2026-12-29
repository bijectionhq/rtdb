#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_history;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::{database::Version, line::{Lsn, WriterEpoch}}; }

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/storage-encoding/src/restore_interval.rs"]
pub mod interval;
pub mod basis { pub use crate::interval::UndoneSpan; }

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/undone.rs"]
mod undone;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_domain;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/domain/src/cut_selection.rs"]
pub mod cut_selection;

#[path = "../../../rust/crates/history/src/basis/interval.rs"]
pub mod interval;
pub mod basis { pub use crate::interval::RestoreLink; }
#[path = "../../../rust/crates/history/src/basis/selection.rs"]
mod selection;

#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/floor_step.rs"]
mod time_floor;
#[path = "../../../rust/crates/writer-retention/src/retention/floor_step.rs"]
mod version_floor;

mod laws;

fn main() {}

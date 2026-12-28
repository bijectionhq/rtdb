#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_history;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/history/src/basis/interval.rs"]
pub mod interval;
pub mod basis { pub use crate::interval::UndoneSpan; }

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/undone.rs"]
mod undone;

mod laws;

fn main() {}

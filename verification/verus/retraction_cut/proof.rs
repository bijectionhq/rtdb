#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/format/src/timeseries/retraction_cut.rs"]
mod retraction_cut;
#[path = "../../../rust/crates/format/src/timeseries/row_masks.rs"]
mod row_masks;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/standing_slot.rs"]
mod standing_slot;
#[path = "../../../rust/crates/value/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/timeseries/retraction_frame.rs"]
mod retraction_frame;
#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;

mod laws;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}

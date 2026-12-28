#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_domain;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/id/place.rs"]
mod place;
mod id { pub use crate::place::Place; }
#[path = "../../../rust/crates/domain/src/cell/number.rs"]
mod number;
#[path = "../../../rust/crates/domain/src/cell/routing.rs"]
mod routing;
pub use routing::Cell;
mod cell {
    pub use crate::routing::Cell;
    pub use crate::interval::{CellRange, end_of};
}

#[path = "../../../rust/crates/domain/src/cell/interval.rs"]
mod interval;
pub use interval::{CellRange, PLACE_CELLS};
#[path = "../../../rust/crates/domain/src/cell/ownership.rs"]
mod ownership;

#[path = "../../../rust/crates/fold-persisted/src/history/placement_values/range.rs"]
mod range;
pub use range::PlacedRange;
#[path = "../../../rust/crates/fold-persisted/src/history/placement_values/intervals.rs"]
mod intervals;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/carriers/carriers_step.rs"]
mod carriers_step;
#[path = "../../../rust/crates/format-keys/src/log_record/record_step.rs"]
mod record_step;
#[path = "../../../rust/crates/storage-encoding/src/coord/coord_step.rs"]
mod coord_step;
#[path = "../../../rust/crates/tx/src/follower/step.rs"]
mod step;

mod laws;

fn main() {}

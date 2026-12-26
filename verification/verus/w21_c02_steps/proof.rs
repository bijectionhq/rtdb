#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/id/place.rs"]
mod place;
mod id { pub use crate::place::Place; }
#[path = "../../../rust/crates/value/src/cell/number.rs"]
mod number;
#[path = "../../../rust/crates/value/src/cell/routing.rs"]
mod routing;
mod cell { pub use crate::routing::Cell; }

#[path = "../../../rust/crates/domain/src/cell/interval.rs"]
mod interval;
pub use interval::{CellRange, PLACE_CELLS};
#[path = "../../../rust/crates/domain/src/cell/ownership.rs"]
mod ownership;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/carriers/carriers_step.rs"]
mod carriers_step;
#[path = "../../../rust/crates/format/src/log_record/record_step.rs"]
mod record_step;
#[path = "../../../rust/crates/value/src/coord/coord_step.rs"]
mod coord_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/clock_bounds/clock_bounds_step.rs"]
mod clock_bounds_step;
#[path = "../../../rust/crates/tx/src/follower/step.rs"]
mod step;

mod laws;

fn main() {}

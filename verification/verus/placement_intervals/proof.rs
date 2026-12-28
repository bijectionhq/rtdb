#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/id/place.rs"]
mod place;
pub use place::Place;
mod id { pub use crate::Place; }
#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/row_address.rs"]
mod row_address;
#[path = "../../../rust/crates/domain/src/cell/number.rs"]
mod number;
#[path = "../../../rust/crates/domain/src/cell/routing.rs"]
mod routing;

#[path = "../../../rust/crates/domain/src/cell/interval.rs"]
mod interval;
pub use interval::{CellRange, PLACE_CELLS};
#[path = "../../../rust/crates/domain/src/cell/hash_range.rs"]
mod hash_range;

mod laws;

fn main() {}

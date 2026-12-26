#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/domain/src/cell/interval.rs"]
mod interval;
pub use interval::{CellRange, PLACE_CELLS};
#[path = "../../../rust/crates/domain/src/cell/hash_range.rs"]
mod hash_range;

mod laws;

fn main() {}

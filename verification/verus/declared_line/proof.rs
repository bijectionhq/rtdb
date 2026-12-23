#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/fold-persisted/src/history/value_line.rs"]
mod value_line;

#[path = "../../../rust/crates/fold-persisted/src/history/declared_line.rs"]
mod declared_line;

mod laws;

fn main() {}

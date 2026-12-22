#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/format/src/timeseries/retraction_cut.rs"]
mod retraction_cut;

mod laws;

#[path = "../../../rust/crates/value/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}

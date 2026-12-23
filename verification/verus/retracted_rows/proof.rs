#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the cut.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/format/src/timeseries/retracted_rows.rs"]
mod retracted_rows;

#[path = "../../../rust/crates/format/src/time_rows.rs"]
mod time_rows;

#[path = "../../../rust/crates/value/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

mod laws;

fn main() {}

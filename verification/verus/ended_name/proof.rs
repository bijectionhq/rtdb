#![feature(proc_macro_hygiene)]

extern crate self as rtdb_cell_records;

pub mod head_look { pub use crate::told_end; }

#[path = "../../../rust/crates/cell-records/src/head_look/told_end.rs"]
pub mod told_end;

#[path = "../../../rust/crates/cell-registers/src/ended_name.rs"]
pub mod ended_name;

mod laws;

fn main() {}

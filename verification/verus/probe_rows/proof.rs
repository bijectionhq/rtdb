#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/columnar/src/row_runs.rs"]
mod row_runs;

#[path = "../../../rust/crates/columnar/src/probe_rows.rs"]
mod probe_rows;

#[path = "../../../rust/crates/columnar/src/join_growth.rs"]
mod join_growth;

mod laws;

fn main() {}

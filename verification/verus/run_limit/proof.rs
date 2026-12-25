#![feature(proc_macro_hygiene)]

extern crate self as rtdb_columnar;

#[path = "../../../rust/crates/columnar/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/format/src/batch_ipc/run_limit.rs"]
mod run_limit;

mod laws;

fn main() {}

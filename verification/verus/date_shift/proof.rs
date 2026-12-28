#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;

pub mod logical { pub use crate::time_unit::TimeUnit; }

#[path = "../../../rust/crates/lang/src/date_shift.rs"]
pub mod date_shift;

fn main() {}

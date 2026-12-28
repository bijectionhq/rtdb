#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/history/src/basis/interval.rs"]
pub mod interval;
pub mod basis { pub use crate::interval::RestoreLink; }

#[path = "../../../rust/crates/history/src/basis/time_span.rs"]
mod time_span;

#[path = "../../../rust/crates/history/src/basis/time_search.rs"]
mod time_search;

mod laws;

fn main() {}

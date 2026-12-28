#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_blob;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/blob/src/object/gathering.rs"]
mod gathering;
pub use gathering::{Observed, ReadSince};
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::DatabaseId, line::Version}; }

#[path = "../../../rust/crates/reclaim/src/family_end.rs"]
mod family_end;

mod laws;

fn main() {}

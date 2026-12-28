#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;

#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;

pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::{DatabaseId, Version}};
}

#[path = "../../../rust/crates/fold-persisted/src/history/named_cut.rs"]
mod named_cut;

mod laws;

fn main() {}

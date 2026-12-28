#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord {
    pub use crate::line::WriterEpoch;
}

#[path = "../../../rust/crates/writer/src/pipeline/seat/occupancy.rs"]
mod occupancy;
#[path = "../../../rust/crates/writer/src/pipeline/seat/phase.rs"]
mod phase;
#[path = "../../../rust/crates/writer/src/pipeline/seat/view.rs"]
mod view;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord {
    pub use crate::line::WriterEpoch;
}

#[path = "../../../rust/crates/writer/src/pipeline/seat/occupancy.rs"]
mod occupancy;
#[path = "../../../rust/crates/writer/src/pipeline/seat/recovery_cause.rs"]
mod recovery_cause;
#[path = "../../../rust/crates/writer/src/pipeline/seat/tenure_step.rs"]
mod tenure_step;

mod laws;

fn main() {}

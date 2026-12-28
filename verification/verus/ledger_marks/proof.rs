#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, DatabaseId, TimedCut}, line::{Version, WriterEpoch}};
}

#[path = "../../../rust/crates/erase-ledger/src/masking_mark/decision.rs"]
mod decision;
#[path = "../../../rust/crates/erase-ledger/src/retirement/record.rs"]
mod record;
mod retirement {
    pub(crate) use crate::record::*;
}
#[path = "../../../rust/crates/erase-ledger/src/masking_mark/ledger.rs"]
mod ledger;

mod laws;

fn main() {}

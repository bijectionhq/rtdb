#![feature(proc_macro_hygiene)]

extern crate self as rtdb_history;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::{DatabaseId, Version}};
}

#[path = "../../../rust/crates/history/src/attachment/read_bound.rs"]
pub mod read_bound;
pub mod attachment {
    pub use crate::read_bound;
}

mod laws;
#[path = "../../../rust/crates/adapter-services/src/data/service/parked_step.rs"]
mod parked_step;
#[path = "../../../rust/crates/database/src/serving/cut_step.rs"]
mod cut_step;

fn main() {}

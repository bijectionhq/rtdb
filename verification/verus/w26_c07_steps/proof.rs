#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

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
#[path = "../../../rust/crates/session/src/snapshot_token/named.rs"]
mod named;

#[path = "../../../rust/crates/typed-model/src/filter/instants.rs"]
pub mod instants;
pub mod filter { pub use crate::instants; }
#[path = "../../../rust/crates/value/src/valid_time.rs"]
pub mod valid_time;
pub mod model { pub use crate::valid_time::{self, ValidTime}; }
#[path = "../../../rust/crates/typed-model/src/submit/instant.rs"]
pub mod instant;

#[path = "../../../rust/crates/typed-model/src/submit/edit_time.rs"]
mod edit_time;
#[path = "../../../rust/crates/fold-persisted/src/sections/rows_step.rs"]
mod rows_step;
#[path = "../../../rust/crates/eval/src/run/column/scalars_step.rs"]
mod scalars_step;

mod laws;

fn main() {}

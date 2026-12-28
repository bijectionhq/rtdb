#![feature(proc_macro_hygiene)]

extern crate self as rtdb_log;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::WriterEpoch, database::Version};
}

#[path = "../../../rust/crates/log/src/seat/owned.rs"]
mod owned;
pub mod seat {
    pub use crate::owned::HeadOwnedNow;
}

#[path = "../../../rust/crates/writer/src/pipeline/fresh/confirm_step.rs"]
pub mod confirm_step;

#[path = "../../../rust/crates/log/src/fresh/joining.rs"]
pub mod joining;
pub use joining::{Join as RoundJoin, join as join_round};

#[path = "../../../rust/crates/database/src/view_cache/turns.rs"]
pub mod turns;

mod laws;

fn main() {}

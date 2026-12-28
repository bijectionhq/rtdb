#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_log;
extern crate self as rtdb_tx;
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
#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

// The token that a serving mode holds, down to the round and the replay that form it.
#[path = "../../../rust/crates/log/src/ends.rs"]
pub mod ends;
#[path = "../../../rust/crates/log/src/segment_log/replay_order.rs"]
mod replay_order;
#[path = "../../../rust/crates/tx/src/replay/visit.rs"]
mod visit;
pub mod replay {
    pub use crate::visit::Replayed;
}
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/cursor.rs"]
mod cursor;
use cursor::Serving;

#[path = "../../../rust/crates/writer/src/pipeline/seat/recovery_cause.rs"]
mod recovery_cause;
use recovery_cause::RecoveryCause;
#[path = "../../../rust/crates/writer/src/pipeline/seat/mode.rs"]
mod mode;
#[path = "../../../rust/crates/writer/src/pipeline/seat/occupancy.rs"]
mod occupancy;
#[path = "../../../rust/crates/writer/src/pipeline/seat/phase.rs"]
mod phase;
#[path = "../../../rust/crates/writer/src/pipeline/seat/tenure_step.rs"]
mod tenure_step;
#[path = "../../../rust/crates/writer/src/pipeline/seat/view.rs"]
mod view;
#[path = "../../../rust/crates/writer/src/pipeline/seat/serving.rs"]
mod serving;

mod laws;

fn main() {}

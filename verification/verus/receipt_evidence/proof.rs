#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as logkeeper_contract;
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
pub use line::Lsn;

#[path = "../../../rust/crates/tx/src/replay/replay_order.rs"]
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

pub mod seat {
    pub(crate) use crate::mode::ServesNow;
}

#[path = "../../../rust/crates/writer/src/pipeline/fresh/confirm_step.rs"]
mod confirm_step;
mod fresh {
    pub(crate) use crate::confirm_step::ReadThrough;
}

#[path = "../../../rust/crates/writer/src/pipeline/receipt_evidence.rs"]
mod receipt_evidence;

mod laws;

#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}

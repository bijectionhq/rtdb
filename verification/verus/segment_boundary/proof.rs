#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_tx;
extern crate self as rtdb_log;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod basis_cut;
pub mod coord {
    pub use crate::{basis_cut::{Cut, TimedCut}, database::DatabaseId, line::{Lsn, WriterEpoch}, database::Version};
}
#[path = "../../../rust/crates/fold-persisted/src/sections/catalog/cut.rs"]
pub mod sections;
#[path = "../../../rust/crates/tx/src/replay/replay_order.rs"]
mod replay_order;
#[path = "../../../rust/crates/tx/src/replay/cut.rs"]
mod cut;
#[path = "../../../rust/crates/tx/src/replay/visit.rs"]
mod visit;
pub mod replay {
    pub use crate::visit::Replayed;
}
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/cursor.rs"]
mod pipeline;
#[path = "../../../rust/crates/writer/src/pipeline/writer/inquiry.rs"]
mod inquiry;
#[path = "../../../rust/crates/writer/src/speculation/durable.rs"]
mod durable;
#[path = "../../../rust/crates/writer/src/pipeline/writer/decisions/decisions_w30_step.rs"]
mod decisions_w30_step;
#[path = "../../../rust/crates/writer/src/pipeline/replay/evidence_step.rs"]
mod evidence_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/append/stamped.rs"]
mod stamped;
#[path = "../../../rust/crates/value/src/error/diagnostics.rs"]
mod diagnostics;
#[path = "../../../rust/crates/tx-contract/src/receipt_status/status.rs"]
mod status;
#[path = "../../../rust/crates/value/src/outcome.rs"]
mod outcome;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/storage-encoding/src/position/key.rs"]
pub mod position;

#[path = "../../../rust/crates/fold-persisted/src/basis_head.rs"]
mod basis_head;

#[path = "../../../rust/crates/fold-persisted/src/live/boundary.rs"]
mod boundary;
pub mod live {
    pub use crate::boundary::Boundary;
}
mod laws;

#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}

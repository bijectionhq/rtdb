#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/tx-contract/src/system_time.rs"]
mod production;

#[path = "../../../rust/crates/tx-contract/src/adapter/clock.rs"]
mod adapter_clock;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_query;
extern crate self as rtdb_read;
extern crate self as rtdb_submit;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/submit/src/submit/erasure.rs"]
mod erasure;
mod submit { pub use crate::erasure::erasure_at; }
#[path = "../../../rust/crates/tx/src/transact/erasure_ids.rs"]
mod erasures;
#[path = "../../../rust/crates/erase-ledger/src/operations.rs"]
mod operations;
extern crate self as rtdb_tx;
extern crate self as rtdb_log;
use production as system_time;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../rust/crates/tx-derive/src/model/granted.rs"]
mod transact;

#[path = "../../../rust/crates/tx-contract/src/transaction_api/settlement.rs"]
mod settlement;

#[path = "../../../rust/crates/tx/src/time_window/fit.rs"]
mod time_window;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;

#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;

mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::{Lsn, WriterEpoch}, database::Version};
}

#[path = "../../../rust/crates/storage-encoding/src/position/key.rs"]
mod position;

#[path = "../../../rust/crates/fold-persisted/src/sections/catalog/cut.rs"]
mod sections;

#[path = "../../../rust/crates/fold-persisted/src/meta/clock.rs"]
mod clock;

#[path = "../../../rust/crates/fold-persisted/src/live/boundary.rs"]
mod boundary;

#[path = "../../../rust/crates/fold-persisted/src/live/event_revision.rs"]
mod event_revision;

#[path = "../../../rust/crates/frame-evidence/src/frame_header/version_line.rs"]
mod version_line;


#[path = "../../../rust/crates/tx/src/replay/replay_order.rs"]
mod replay_order;
#[path = "../../../rust/crates/tx/src/replay/visit.rs"]
mod visit;
pub mod replay {
    pub use crate::visit::Replayed;
}

#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/cursor.rs"]
mod pipeline;

#[path = "../../../rust/crates/writer/src/pipeline/sequencer.rs"]
mod sequencer;

mod laws;
mod link_projection;

#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}

#[cfg(not(verus_keep_ghost))]
const CORRESPONDENCE: &[&str] = &[
    include_str!("../../../rust/crates/writer/src/speculation.rs"),
    include_str!("../../../rust/crates/tx/src/transact/decide.rs"),
    include_str!("../../../rust/crates/resolve/src/resolver/writer_batch.rs"),
];

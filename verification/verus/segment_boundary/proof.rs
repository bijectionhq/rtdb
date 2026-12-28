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
#[path = "../../../rust/crates/log/src/segment_log/replay_order.rs"]
mod replay_order;
#[path = "../../../rust/crates/log/src/seat/selection.rs"]
mod selection;
#[path = "../../../rust/crates/tx/src/replay/cut.rs"]
mod cut;
#[path = "../../../rust/crates/tx/src/replay/visit.rs"]
mod visit;
pub mod replay {
    pub use crate::cut::{SegmentOpening, SegmentStart};
    pub use crate::visit::Replayed;
}
#[path = "../../../rust/crates/log/src/ends.rs"]
pub mod ends;
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/cursor.rs"]
mod cursor;
#[path = "../../../rust/crates/writer/src/pipeline/writer/inquiry.rs"]
mod inquiry;
#[path = "../../../rust/crates/writer/src/speculation/durable.rs"]
mod durable;
#[path = "../../../rust/crates/writer/src/pipeline/refresh.rs"]
mod refresh;
#[path = "../../../rust/crates/writer/src/pipeline/writer/append/stamped.rs"]
mod stamped;
#[path = "../../../rust/crates/value/src/error/diagnostics.rs"]
mod diagnostics;
#[path = "../../../rust/crates/tx-contract/src/receipt_status/status.rs"]
mod status;
#[path = "../../../rust/crates/value/src/outcome.rs"]
mod outcome;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/position/key.rs"]
pub mod position;

// The capture reads only the recorded time of the journal's cut; the native carrier's digest and pending
// fields are not inspected, so this carrier keeps the one field it reads.
pub mod scoped_head {
    #[derive(Clone, Copy)]
    pub struct RecordedCut {
        pub time_micros: Option<i64>,
    }
}
#[path = "../../../rust/crates/fold-persisted/src/persisted/basis_head.rs"]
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

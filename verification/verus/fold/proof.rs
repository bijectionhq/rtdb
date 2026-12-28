#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_tx;
extern crate self as rtdb_log;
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
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::{Lsn, WriterEpoch}, database::Version};
}

mod ack;
mod foldable_log;
mod laws;
mod line_log;
mod projections;
mod ready;

#[path = "../../../rust/crates/log/src/segment_log/replay_order.rs"]
mod replay_order;

#[path = "../../../rust/crates/log/src/segment_log/retained/reading.rs"]
mod reading;

#[path = "../../../rust/crates/log/src/segment_log/packet.rs"]
mod packet;

#[path = "../../../rust/crates/tx/src/replay/anchor.rs"]
mod anchor;

#[path = "../../../rust/crates/tx/src/replay/charges.rs"]
mod charges;

#[path = "../../../rust/crates/tx/src/replay/checkpoint.rs"]
mod checkpoint;

#[path = "../../../rust/crates/tx/src/replay/frame_index.rs"]
mod frame_index;

#[path = "../../../rust/crates/tx/src/replay/roots.rs"]
mod roots;

mod root_rotation;

#[path = "../../../rust/crates/tx/src/replay/visit.rs"]
mod visit;

#[path = "../../../rust/crates/tx/src/replay/quiet.rs"]
mod quiet;

#[path = "../../../rust/crates/tx/src/replay/standing.rs"]
mod standing;
pub mod replay {
    pub use crate::visit::Replayed;
}

#[path = "../../../rust/crates/tx/src/replay/chain.rs"]
mod chain;

#[path = "../../../rust/crates/log/src/ends.rs"]
pub mod ends;
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/cursor.rs"]
mod cursor;

mod journal_checkpoint;

mod journal_pages;

#[path = "../../../rust/crates/frame-evidence/src/frame_header/placement.rs"]
mod placement;

#[path = "../../../rust/crates/frame-evidence/src/frame_header/version_line.rs"]
mod version_line;

#[path = "../../../rust/crates/catalog/src/page_names/readback.rs"]
mod readback;

#[path = "../../../rust/crates/fold-persisted/src/history/value_line.rs"]
mod value_line;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
#[path = "../../../rust/crates/storage-encoding/src/algebra/fold.rs"]
pub mod algebra_fold;
#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_cut as cut; pub use crate::algebra_fold as fold; pub use crate::algebra_join as join; }

fn main() {}

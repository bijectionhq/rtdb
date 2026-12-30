//! Small values of the fold with every method proved: the versions of a filtered place entry, the caps of inherited files, the cells
//! of a placed range, and the rows that a dropped table leaves behind.
#![feature(proc_macro_hygiene)]

extern crate self as rtdb_catalog;
extern crate self as rtdb_domain;
extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/catalog/src/fork_cap.rs"]
mod fork_cap;
pub use fork_cap::ForkCap;

pub mod cell {
    #[derive(Clone, Copy)]
    pub enum Cell { Home, At(u64) }
}

#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;

/// The parts of a stored event that these files ask for.
pub mod time {
    pub use crate::event_op::EventOp;

    #[derive(Clone, Copy)]
    pub struct TxId(pub i64);
    #[derive(Clone, Copy)]
    pub struct EventPosition { pub transaction: TxId, pub ordinal: u64 }
    #[derive(Clone, Copy)]
    pub struct EventHeader {
        pub position: Option<EventPosition>,
        pub system_from: crate::timestamp::Timestamp,
        pub op: EventOp,
    }
}

#[path = "../../../rust/crates/fold-persisted/src/history/definitions/line.rs"]
mod line;
mod history {
    pub(crate) use crate::line::Line as DefinitionLine;
}
#[path = "../../../rust/crates/fold-persisted/src/census/counted.rs"]
mod counted;
#[path = "../../../rust/crates/fold-persisted/src/census/hidden.rs"]
mod hidden;
mod census {
    pub use crate::hidden::commit_version;
    #[cfg(verus_keep_ghost)]
    pub use crate::hidden::commit_of;
}
#[path = "../../../rust/crates/fold-persisted/src/snapshot/drops/generation_step.rs"]
mod generation_step;
#[path = "../../../rust/crates/fold-persisted/src/snapshot/drops/shown.rs"]
mod shown;
#[path = "../../../rust/crates/fold-persisted/src/history/lineage/caps.rs"]
mod caps;
#[path = "../../../rust/crates/fold-persisted/src/history/placement_values/range.rs"]
mod range;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/selection/versions.rs"]
mod versions;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/seek/counted.rs"]
mod counted_batches;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/seek/distinct.rs"]
mod distinct;
#[path = "../../../rust/crates/storage-encoding/src/walks.rs"]
mod walks;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/seek/restored.rs"]
mod restored;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/numbered.rs"]
mod numbered;

fn main() {}

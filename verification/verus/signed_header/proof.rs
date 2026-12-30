#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_domain;
extern crate self as logkeeper_contract;
extern crate self as rtdb_history;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/framing.rs"]
pub mod framing;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/codec.rs"]
pub mod codec;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::{DatabaseId, Version}, line::{Lsn, WriterEpoch}};
}
pub use line::Lsn;

/// What the header carries and no checked function looks into, and the refusals, whose words nobody reads here.
mod carried {
    use crate::{coordinates::FrameCoordinates, line::Lsn, database::Version};
    use vstd::prelude::*;

    verus! {
    pub struct Anomaly(pub Vec<u8>);
    pub struct IdleRound(pub Vec<u8>);
    pub struct SegmentHeader(pub Vec<u8>);

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct SegmentId(pub u128);

    pub struct ClusterId(pub String);

    impl ClusterId { pub fn as_str(&self) -> &str { self.0.as_str() } }

    #[derive(Clone, Copy)]
    pub struct ClockBounds { pub max_behind_us: u64, pub max_ahead_us: u64, pub max_rate_ppm: u32 }

    impl ClockBounds {
        pub const EXACT: ClockBounds = ClockBounds { max_behind_us: 0, max_ahead_us: 0, max_rate_ppm: 0 };
    }

    pub fn malformed() -> Anomaly { Anomaly(Vec::new()) }
    pub fn extension_unsupported() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unmapped_version() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unaligned_cut() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unheld_version() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unsupported_stream(_at: FrameCoordinates) -> Anomaly { Anomaly(Vec::new()) }
    pub fn misaligned(_at: Lsn, _version: Version, _offset: i64) -> Anomaly { Anomaly(Vec::new()) }
    pub fn own_history() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unfit_import() -> Anomaly { Anomaly(Vec::new()) }
    }
}
pub use carried::{ClusterId, SegmentHeader, SegmentId};
pub mod lapse { pub use crate::carried::ClockBounds; }
use carried::{
    extension_unsupported, malformed, misaligned, own_history, unaligned_cut, unfit_import, unheld_version, unmapped_version,
    unsupported_stream,
};
pub mod error {
    pub use crate::carried::Anomaly;
    pub type Result<T> = std::result::Result<T, Anomaly>;
}
mod idle { pub use crate::carried::IdleRound; }

#[path = "../../../rust/crates/frame-evidence/src/frame_header/version_line.rs"]
mod version_line;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/coordinates.rs"]
mod coordinates;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/line_place.rs"]
mod line_place;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/commitment.rs"]
mod commitment;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/header.rs"]
mod header;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/decision_kind.rs"]
mod decision_kind;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/local.rs"]
mod local;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/layout.rs"]
mod layout;

#[path = "../../../rust/crates/domain/src/birth_terms/statement.rs"]
mod statement;
#[path = "../../../rust/crates/history/src/identity/imported.rs"]
mod imported;
#[path = "../../../rust/crates/history/src/identity/birth.rs"]
mod birth;
mod lineage { pub use crate::birth::{Birth, LinePlace}; }

mod laws;

fn main() {}

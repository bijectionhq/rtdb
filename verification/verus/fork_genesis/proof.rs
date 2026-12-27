#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, DatabaseId, TimedCut}, line::{Lsn, Version, WriterEpoch}};
}

/// The refusals, whose words nobody reads here, and the coordinates of a frame, which no birth holds.
mod carried {
    use vstd::prelude::*;

    verus! {
    pub struct Anomaly(pub Vec<u8>);

    pub fn own_history() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unfit_import() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unknown_lineage_policy() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unset_statement() -> Anomaly { Anomaly(Vec::new()) }
    pub fn imported_catalog() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unsigned_cut() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unsigned_cap() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unopened_filter() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unmapped_version() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unaligned_cut() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unheld_version() -> Anomaly { Anomaly(Vec::new()) }
    pub fn malformed() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unsupported_stream(_at: crate::coordinates::FrameCoordinates) -> Anomaly { Anomaly(Vec::new()) }
    pub fn misaligned(_at: crate::line::Lsn, _version: crate::line::Version, _offset: i64) -> Anomaly { Anomaly(Vec::new()) }
    }
}
use carried::{
    imported_catalog, malformed, misaligned, own_history, unaligned_cut, unfit_import, unheld_version, unknown_lineage_policy,
    unmapped_version, unopened_filter, unset_statement, unsigned_cap, unsigned_cut, unsupported_stream,
};
pub mod error {
    pub use crate::carried::Anomaly;
    pub type Result<T> = std::result::Result<T, Anomaly>;
}

extern crate self as logkeeper_contract;
pub use line::Lsn;
#[path = "../../../rust/crates/history/src/frame_header/version_line.rs"]
mod version_line;
#[path = "../../../rust/crates/history/src/frame_header/coordinates.rs"]
mod coordinates;
mod frame_header {
    pub use crate::coordinates::{FrameCoordinates, FrameStream};
    pub(crate) use crate::version_line::alignment;
}

#[path = "../../../rust/crates/history/src/lineage/statement.rs"]
mod statement;
#[path = "../../../rust/crates/history/src/lineage/imported.rs"]
mod imported;
#[path = "../../../rust/crates/history/src/lineage/birth.rs"]
mod birth;
#[path = "../../../rust/crates/history/src/lineage/fork_genesis.rs"]
mod fork_genesis;

mod laws;

fn main() {}

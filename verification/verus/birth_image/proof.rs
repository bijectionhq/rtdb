#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/value/src/submessage.rs"]
pub mod submessage;
#[path = "../../../rust/crates/value/src/proto_field.rs"]
pub mod proto_field;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, DatabaseId, TimedCut}, line::{Version, WriterEpoch}};
}

/// The refusals, whose words nobody reads here, and the coordinates of a frame, which no birth holds.
mod carried {
    use crate::proto_field::FieldError;
    use vstd::prelude::*;

    verus! {
    pub struct Anomaly(pub Vec<u8>);

    pub fn own_history() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unfit_import() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unknown_lineage_policy() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unset_statement() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unread_birth(_error: FieldError) -> Anomaly { Anomaly(Vec::new()) }
    pub fn unmapped_version() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unaligned_cut() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unheld_version() -> Anomaly { Anomaly(Vec::new()) }
    pub fn malformed() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unsupported_stream(_at: crate::coordinates::FrameCoordinates) -> Anomaly { Anomaly(Vec::new()) }
    pub fn misaligned(_at: crate::line::Lsn, _version: crate::line::Version, _offset: i64) -> Anomaly { Anomaly(Vec::new()) }
    }
}
use carried::{
    malformed, misaligned, own_history, unaligned_cut, unfit_import, unheld_version, unknown_lineage_policy, unmapped_version,
    unread_birth, unset_statement, unsupported_stream,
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
#[path = "../../../rust/crates/history/src/lineage/birth_image.rs"]
mod birth_image;

mod laws;

fn main() {}

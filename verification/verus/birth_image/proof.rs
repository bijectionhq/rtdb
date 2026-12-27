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

/// The refusals, whose words nobody reads here.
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
    }
}
use carried::{
    own_history, unfit_import, unknown_lineage_policy,
    unread_birth, unset_statement,
};
pub mod error {
    pub use crate::carried::Anomaly;
    pub type Result<T> = std::result::Result<T, Anomaly>;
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

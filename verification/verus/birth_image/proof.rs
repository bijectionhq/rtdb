#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/storage-encoding/src/submessage.rs"]
pub mod submessage;
#[path = "../../../rust/crates/storage-encoding/src/proto_field.rs"]
pub mod proto_field;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::WriterEpoch, database::Version};
}

/// The refusals, whose words nobody reads here.
mod carried {
    use crate::proto_field::FieldError;
    use vstd::prelude::*;

    verus! {
    pub struct Anomaly(pub Vec<u8>);

    pub fn own_history() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unfit_import() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unset_statement() -> Anomaly { Anomaly(Vec::new()) }
    pub fn unread_birth(_error: FieldError) -> Anomaly { Anomaly(Vec::new()) }
    }
}
use carried::{
    own_history, unfit_import,
    unread_birth, unset_statement,
};
pub mod error {
    pub use crate::carried::Anomaly;
    pub type Result<T> = std::result::Result<T, Anomaly>;
}

#[path = "../../../rust/crates/domain/src/birth_terms/statement.rs"]
mod statement;
#[path = "../../../rust/crates/history/src/identity/imported.rs"]
mod imported;
#[path = "../../../rust/crates/history/src/identity/birth.rs"]
mod birth;
#[path = "../../../rust/crates/history/src/identity/birth_image.rs"]
mod birth_image;

mod laws;

fn main() {}

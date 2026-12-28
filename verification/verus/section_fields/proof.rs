//! The sections whose message holds only numbers and digests, as shipped. Each reads back as what was written.
#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/value/src/submessage.rs"]
pub mod submessage;
#[path = "../../../rust/crates/value/src/proto_field.rs"]
pub mod proto_field;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::DatabaseId, line::Version};
}

#[path = "../../../rust/crates/fold-persisted/src/sections/fields.rs"]
pub mod fields;
#[path = "../../../rust/crates/fold-persisted/src/sections/plain.rs"]
mod plain;
mod sections {
    pub use crate::fields;
}
#[path = "../../../rust/crates/fold-persisted/src/history/decided_through/newest.rs"]
mod newest;
#[path = "../../../rust/crates/fold-persisted/src/history/index_rows/record.rs"]
mod record;

mod laws;

fn main() {}

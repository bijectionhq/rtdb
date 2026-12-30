//! The sections whose message holds only numbers and digests, as shipped. Each reads back as what was written.
#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
#[path = "../../../rust/crates/value/src/database/order.rs"]
mod database_order;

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
    pub use crate::database::{DatabaseId, Version};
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
#[path = "../../../rust/crates/fold-persisted/src/history/index_rows_w46_step.rs"]
mod index_rows_w46_step;

mod laws;

fn main() {}

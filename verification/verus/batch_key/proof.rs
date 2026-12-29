#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../rust/crates/fold-core/src/temporal/time_map/batch_key.rs"]
mod batch_key;

#[path = "../../../rust/crates/storage-encoding/src/id/table.rs"]
mod table;

mod id {
    pub use crate::table::TableRef;
}

#[path = "../../../rust/crates/storage-encoding/src/id/receipts.rs"]
mod receipts;

#[path = "../../../rust/crates/fold-core/src/temporal/table_class.rs"]
mod table_class;

mod laws;

fn main() {}

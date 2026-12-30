#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/storage-encoding/src/identity_order.rs"]
pub mod identity_order;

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

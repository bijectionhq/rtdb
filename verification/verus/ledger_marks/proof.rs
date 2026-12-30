#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
#[path = "../../../rust/crates/value/src/database/order.rs"]
pub mod database_order;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::WriterEpoch, database::Version};
}

#[path = "../../../rust/crates/erase-ledger/src/masking_mark/decision.rs"]
mod decision;
#[path = "../../../rust/crates/erase-ledger/src/retirement/record.rs"]
mod record;
mod retirement {
    pub(crate) use crate::record::*;
}
#[path = "../../../rust/crates/erase-ledger/src/masking_mark/ledger.rs"]
mod ledger;

mod laws;

fn main() {}

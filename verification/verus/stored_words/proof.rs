#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

extern crate self as bytes;
extern crate self as rtdb_history;
extern crate self as rtdb_index;
extern crate self as rtdb_read;
extern crate self as rtdb_submit;
extern crate self as rtdb_value;
extern crate self as uuid;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;

pub mod messages;
pub use messages::{changes, filter, id, logical, model, total, Bytes, Uuid};
pub mod submit {
    pub use crate::messages::submit::*;
}
extern crate self as rtdb_tx_contract;
pub use messages::proto;

#[path = "../../../rust/crates/tx-derive/src/family/words.rs"]
mod words;

mod laws;

fn main() {}

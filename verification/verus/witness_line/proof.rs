#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_submit;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::database::Version; }

mod messages;
pub use messages::submit;

#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/witness_line.rs"]
mod witness_line;

mod laws;

fn main() {}

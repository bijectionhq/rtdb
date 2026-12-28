#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_submit;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod line;
#[path = "../../../rust/crates/storage-encoding/src/keyed.rs"]
pub mod keyed;

mod messages;
pub use messages::{erase, submit};

#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/read_pieces.rs"]
mod read_pieces;

mod laws;

fn main() {}

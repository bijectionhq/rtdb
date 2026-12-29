#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod line;
pub mod coord {
    pub use crate::database::Version;
}
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;

#[path = "../../../rust/crates/fold-core/src/erasure/mark_step.rs"]
mod mark_step;
#[path = "../../../rust/crates/fold-core/src/erasure/join_step.rs"]
mod join_step;

mod laws;

fn main() {}

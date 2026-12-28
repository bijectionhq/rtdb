#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_changes;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
mod iid;
pub mod id { pub use crate::iid::Iid; }
#[path = "../../../rust/crates/storage-encoding/src/iid_order.rs"]
pub mod iid_order;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::database::Version; }

#[path = "../../../rust/crates/changes/src/changes/delivery.rs"]
mod delivery;
#[path = "../../../rust/crates/changes/src/changes/writer_cursor.rs"]
mod writer_cursor;
pub mod changes {
    pub use crate::delivery::{is_owed, is_within, owed};
    pub use crate::writer_cursor::WriterChangeCursor;
}

#[path = "../../../rust/crates/adapter-feeds/src/ordered_reads/erase_line.rs"]
mod erase_line;
mod ordered_reads { pub use crate::erase_line::EraseLine; }
#[path = "../../../rust/crates/adapter-feeds/src/feeds/page_start.rs"]
mod page_start;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/page_span.rs"]
mod page_span;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/opening.rs"]
mod opening;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/noted_erases.rs"]
mod noted_erases;

mod laws;

fn main() {}

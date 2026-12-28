#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/storage-encoding/src/span_walk.rs"]
mod span_walk;
#[path = "../../../rust/crates/blob/src/object/listing.rs"]
mod listing;
#[path = "../../../rust/crates/blob/src/object/listing_walk.rs"]
mod listing_walk;
#[path = "../../../rust/crates/cell-registers/src/records/key_page.rs"]
mod key_page;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/staged_payload/unit_order.rs"]
mod unit_order;
#[path = "../../../rust/crates/storage-encoding/src/page.rs"]
pub mod page;

mod laws;

fn main() {}

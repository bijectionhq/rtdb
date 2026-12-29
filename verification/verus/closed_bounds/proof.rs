#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
#[path = "../../../rust/crates/storage-encoding/src/identity_order.rs"]
pub mod identity_order;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::database::{DatabaseId, Version}; }
#[path = "../../../rust/crates/storage-encoding/src/id/table.rs"]
mod table;
#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
mod iid;
pub mod id { pub use crate::{iid::Iid, table::TableRef}; }
#[path = "../../../rust/crates/storage-encoding/src/iid_order.rs"]
pub mod iid_order;
#[path = "../../../rust/crates/storage-encoding/src/key_id/stored.rs"]
pub mod key_id;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
pub mod timestamp_order;

#[path = "../../../rust/crates/fold-core/src/erasure/mark_step.rs"]
mod mark_step;
#[path = "../../../rust/crates/fold-core/src/erasure/mark_compare.rs"]
mod mark_compare;
#[path = "../../../rust/crates/fold-core/src/erasure/join_step.rs"]
mod join_step;
#[path = "../../../rust/crates/fold-core/src/erasure/posting_step.rs"]
mod posting_step;
#[path = "../../../rust/crates/fold-core/src/erasure/bind_step.rs"]
mod bind_step;
#[path = "../../../rust/crates/fold-core/src/erasure/closed_bounds.rs"]
mod closed_bounds;
#[path = "../../../rust/crates/fold-core/src/erasure/attachment_step.rs"]
mod attachment_step;
#[path = "../../../rust/crates/fold-core/src/erasure/dependency_step.rs"]
mod dependency_step;

mod laws;

fn main() {}

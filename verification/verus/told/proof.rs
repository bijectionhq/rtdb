#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as bytes;
extern crate self as rtdb_catalog;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_read;
extern crate self as rtdb_submit;
extern crate self as rtdb_tx_contract;
extern crate self as rtdb_value;
extern crate self as rtdb_wire;
extern crate self as rtdb_adapter_api;

#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::{database::Version, line::{Lsn, WriterEpoch}}; }
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;

#[path = "../../../rust/crates/storage-encoding/src/needed/rule.rs"]
pub mod needed;
#[path = "../../../rust/crates/wire/src/told/cut.rs"]
mod cut;
#[path = "../../../rust/crates/storage-encoding/src/reach.rs"]
pub mod reach;
#[path = "../../../rust/crates/wire/src/told/table.rs"]
pub mod table;

pub mod messages;
pub use messages::{admin, submit, v1};
/// The transaction family imports its own schema alongside the persisted schema at the crate root.
mod family {
    pub(crate) use crate::messages::kept as proto;
}
pub use messages::{folded as fold, folded as proto};
/// `bytes::Bytes`.
pub type Bytes = Vec<u8>;
pub mod trie { pub use crate::messages::trie as proto; }

#[path = "../../../rust/crates/adapter-api/src/carried.rs"]
pub mod carried;
#[path = "../../../rust/crates/adapter-api/src/typed/total_frame.rs"]
mod total_frame;
#[path = "../../../rust/crates/native-api/src/native_fields.rs"]
mod native_fields;
#[path = "../../../rust/crates/fold-persisted/src/said_limits.rs"]
pub mod said_limits;
#[path = "../../../rust/crates/tx-derive/src/family/kept_fields.rs"]
mod kept_fields;
#[path = "../../../rust/crates/fold-persisted/src/history/expiry_carries/checkpoint.rs"]
mod checkpoint;
#[path = "../../../rust/crates/fold-persisted/src/folded_fields.rs"]
mod folded_fields;
#[path = "../../../rust/crates/fold-persisted/src/history/edits_step.rs"]
mod edits_step;
#[path = "../../../rust/crates/fold-persisted/src/history/hold_and_mask_fields.rs"]
mod hold_and_mask_fields;
#[path = "../../../rust/crates/fold-persisted/src/sections/catalog/root_fields.rs"]
mod root_fields;
#[path = "../../../rust/crates/history/src/identity/restore_fields.rs"]
mod restore_fields;
#[path = "../../../rust/crates/catalog/src/named.rs"]
mod named;
pub use named::RunsThrough;
#[path = "../../../rust/crates/catalog/src/publication_fields.rs"]
mod publication_fields;
#[path = "../../../rust/crates/fold-persisted/src/history/cold_summary_fields.rs"]
mod cold_summary_fields;
#[path = "../../../rust/crates/format/src/row_times.rs"]
mod row_times;
#[path = "../../../rust/crates/format/src/time_bounds.rs"]
mod time_bounds;

mod laws;

fn main() {}

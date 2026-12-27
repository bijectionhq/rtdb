#![feature(proc_macro_hygiene)]

extern crate self as bytes;
extern crate self as rtdb_catalog;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_value;
extern crate self as rtdb_wire;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;

#[path = "../../../rust/crates/value/src/needed/rule.rs"]
pub mod needed;
#[path = "../../../rust/crates/wire/src/told/cut.rs"]
mod cut;
#[path = "../../../rust/crates/wire/src/told/disposal.rs"]
pub mod drop_statement;
#[path = "../../../rust/crates/wire/src/told/holds.rs"]
pub mod holds;
#[path = "../../../rust/crates/wire/src/told/reach.rs"]
pub mod reach;
#[path = "../../../rust/crates/wire/src/told/table.rs"]
pub mod table;
#[path = "../../../rust/crates/wire/src/told/unit.rs"]
mod unit;
#[path = "../../../rust/crates/typed-model/src/fence/issued.rs"]
pub mod issued;

pub mod messages;
pub use messages::{cell, data, disposal, submit, v1};
/// The paths by which the readers below name the tables above.
pub mod told { pub use crate::{drop_statement as disposal, holds, reach}; }
pub mod fence { pub use crate::issued; }
/// `rtdb.tx` as `kept_fields.rs` names it, and `rtdb.fold` as `folded_fields.rs` does.
pub mod contract {
    pub use crate::messages::kept as proto;
    pub use crate::messages::folded as fold;
}
pub use messages::folded as proto;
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
#[path = "../../../rust/crates/tx/src/family/kept_fields.rs"]
mod kept_fields;
#[path = "../../../rust/crates/fold-persisted/src/history/expiry_carries/checkpoint.rs"]
mod checkpoint;
#[path = "../../../rust/crates/fold-persisted/src/history/folded_fields.rs"]
mod folded_fields;
#[path = "../../../rust/crates/fold-persisted/src/history/edits_step.rs"]
mod edits_step;
#[path = "../../../rust/crates/fold-persisted/src/history/hold_and_mask_fields.rs"]
mod hold_and_mask_fields;
#[path = "../../../rust/crates/fold-persisted/src/sections/catalog/root_fields.rs"]
mod root_fields;
#[path = "../../../rust/crates/history/src/lineage/restore_fields.rs"]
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

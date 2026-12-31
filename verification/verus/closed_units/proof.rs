#![feature(proc_macro_hygiene)]

// The mounted sources name the crates that own the filter, the bits of a word and the comparison of digests.
extern crate self as rtdb_blob;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_format_keys;
extern crate self as rtdb_unit_store;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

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

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
pub mod field;

#[path = "../../../rust/crates/scalar/src/packed_bits.rs"]
pub mod packed_bits;

#[path = "../../../rust/crates/format-keys/src/trie/filter_frame.rs"]
pub mod filter_frame;

#[path = "../../../rust/crates/format-keys/src/trie/filter_step.rs"]
pub mod filter_step;

pub mod trie {
    pub use crate::filter_frame::bits_for;
    pub use crate::filter_step::{admits, admits_entry, mark_entry};
}

#[path = "../../../rust/crates/blob/src/digest_step.rs"]
pub mod digest_step;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::WriterEpoch, database::Version};
}

// What the listing of a ledger, its masking mark and the head of its retirement say together.
#[path = "../../../rust/crates/erase-ledger/src/masking_mark/decision.rs"]
mod decision;
#[path = "../../../rust/crates/erase-ledger/src/retirement/record.rs"]
mod record;
mod masking_mark {
    pub(crate) use crate::decision;
}
mod retirement {
    pub(crate) use crate::record::*;
}

#[path = "../../../rust/crates/erase-ledger/src/closed_units/pages.rs"]
mod pages;

#[path = "../../../rust/crates/erase-ledger/src/closed_units/runs.rs"]
mod runs;

#[path = "../../../rust/crates/erase-ledger/src/closed_units/relied.rs"]
mod relied;

#[path = "../../../rust/crates/erase-ledger/src/closed_units/kept.rs"]
mod kept;

#[path = "../../../rust/crates/erase-ledger/src/closed_units/own.rs"]
mod own;

// What the masks of a database say of a unit whose erase left them.
#[path = "../../../rust/crates/fold-core/src/erasure/closes_step.rs"]
mod closes_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

// Mounted sources name the crates that own the byte order and the page bounds.
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_format;

pub mod id {
    #[derive(Clone, Copy)]
    pub struct Iid(pub [u8; 16]);
}

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;

#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;

#[path = "../../../rust/crates/storage-encoding/src/flat_truth.rs"]
pub mod flat_truth;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/scalar/src/big_endian_128.rs"]
pub mod big_endian_128;

#[path = "../../../rust/crates/format/src/iid_native.rs"]
pub mod iid_native;

#[path = "../../../rust/crates/format/src/iid_block.rs"]
pub mod iid_block;
pub use iid_block::{intervals_meet, selection_meets};

#[path = "../../../rust/crates/format/src/trie/partition_step.rs"]
mod partition_step;

#[path = "../../../rust/crates/format/src/trie/reach_step.rs"]
pub mod reach_step;

// The production source names the digits and the reach of a page by the module that owns the trie.
mod trie {
    pub(crate) use crate::partition_step;
    pub(crate) use crate::reach_step;
}

#[path = "../../../rust/crates/format/src/page_instants.rs"]
pub mod page_instants;

#[path = "../../../rust/crates/format/src/iid_bounds.rs"]
pub mod iid_bounds;

#[path = "../../../rust/crates/format/src/page_ids.rs"]
pub mod page_ids;

#[path = "../../../rust/crates/format/src/key_bound.rs"]
pub mod key_bound;

#[path = "../../../rust/crates/format/src/page_bounds.rs"]
pub mod page_bounds;

#[path = "../../../rust/crates/format/src/page_times.rs"]
mod page_times;

#[path = "../../../rust/crates/fold-persisted/src/persisted/page_choice.rs"]
mod page_choice;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_format;

extern crate self as rtdb_scalar;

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

#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;

pub mod index_key { pub use crate::bound::*; }

#[path = "../../../rust/crates/format/src/key_bound.rs"]
pub mod key_bound;

#[path = "../../../rust/crates/storage-encoding/src/key_span.rs"]
pub mod key_span;
#[path = "../../../rust/crates/query/src/sections/key_walk.rs"]
pub mod key_walk;

#[path = "../../../rust/crates/storage-encoding/src/primary_order.rs"]
pub mod primary_order;

#[path = "../../../rust/crates/storage-encoding/src/near_list.rs"]
pub mod near_list;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/waiting.rs"]
pub mod waiting;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/live_runs.rs"]
pub mod live_runs;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/nomination.rs"]
pub mod nomination;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/nominee.rs"]
pub mod nominee;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/walk.rs"]
pub mod walk;

mod page_statement;

mod laws;

fn main() {}

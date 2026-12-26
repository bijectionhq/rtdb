#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::DatabaseId, line::Version}; }
#[path = "../../../rust/crates/value/src/id/table.rs"]
mod table;
#[path = "../../../rust/crates/value/src/id/placed.rs"]
mod placed;
#[path = "../../../rust/crates/value/src/id/iid.rs"]
mod iid;
pub mod id { pub use crate::{iid::Iid, table::TableRef}; }
#[path = "../../../rust/crates/value/src/iid_order.rs"]
pub mod iid_order;
#[path = "../../../rust/crates/value/src/unit_digest/stored.rs"]
pub mod unit_digest;
#[path = "../../../rust/crates/value/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/value/src/timestamp_order.rs"]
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

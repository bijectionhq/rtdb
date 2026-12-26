#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::DatabaseId, line::Version}; }
#[path = "../../../rust/crates/value/src/id/table.rs"]
mod table;
pub mod id { pub use crate::table::TableRef; }
#[path = "../../../rust/crates/value/src/unit_digest/stored.rs"]
pub mod unit_digest;
#[path = "../../../rust/crates/value/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/value/src/timestamp_order.rs"]
pub mod timestamp_order;
#[path = "../../../rust/crates/value/src/tighter_limit.rs"]
pub mod tighter_limit;
#[path = "../../../rust/crates/cell-membership/src/membership/snapshot_step.rs"]
pub mod snapshot_step;
#[path = "../../../rust/crates/value/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/value/src/lookup.rs"]
pub mod lookup;
#[path = "../../../rust/crates/typed/src/model/table_name.rs"]
pub mod table_name;
pub mod model { pub use crate::table_name::{self, TableName}; }
#[path = "../../../rust/crates/typed/src/bound/bound_key.rs"]
pub mod bound_key;

#[path = "../../../rust/crates/typed/src/bound/timeline/span.rs"]
pub mod span;
#[path = "../../../rust/crates/typed/src/bound/timeline/scan.rs"]
pub mod scan;
#[path = "../../../rust/crates/typed/src/bound/timeline/at_order.rs"]
pub mod at_order;

#[path = "../../../rust/crates/typed/src/seen.rs"]
mod seen;
#[path = "../../../rust/crates/typed/src/judge/removals.rs"]
mod removals;
#[path = "../../../rust/crates/typed/src/judge/told.rs"]
mod told;

mod laws;

fn main() {}

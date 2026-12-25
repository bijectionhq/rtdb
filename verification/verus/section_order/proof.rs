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
#[path = "../../../rust/crates/value/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/value/src/lookup.rs"]
pub mod lookup;
#[path = "../../../rust/crates/index/src/section/key.rs"]
pub mod key;
pub use key::SectionKey;
#[path = "../../../rust/crates/index/src/section/key_order.rs"]
pub mod key_order;

mod laws;

fn main() {}

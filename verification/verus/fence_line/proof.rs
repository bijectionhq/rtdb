#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::DatabaseId, line::Version}; }
#[path = "../../../rust/crates/value/src/id/table.rs"]
mod table;
pub mod id { pub use crate::table::TableRef; }
#[path = "../../../rust/crates/storage-encoding/src/key_id/stored.rs"]
pub mod key_id;
#[path = "../../../rust/crates/value/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/typed-model/src/fence/lineage.rs"]
pub mod lineage;
#[path = "../../../rust/crates/typed-model/src/fence/issuer_order.rs"]
mod issuer_order;
#[path = "../../../rust/crates/typed-model/src/fence/mark.rs"]
mod mark;
#[path = "../../../rust/crates/typed-model/src/fence/spans.rs"]
mod spans;
#[path = "../../../rust/crates/typed-model/src/fence/reseal.rs"]
mod reseal;

mod laws;

fn main() {}

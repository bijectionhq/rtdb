#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_domain;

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
#[path = "../../../rust/crates/domain/src/cut_selection.rs"]
mod cut_selection;
#[path = "../../../rust/crates/domain/src/table_versions/compare_step.rs"]
mod compare_step;
#[path = "../../../rust/crates/domain/src/table_versions/expected.rs"]
mod expected;
#[path = "../../../rust/crates/domain/src/table_versions/mask.rs"]
mod mask;
mod table_versions { pub use crate::expected::VersionChange; }
#[path = "../../../rust/crates/adapter-api/src/typed/table_versions/mismatch_step.rs"]
mod mismatch_step;
#[path = "../../../rust/crates/adapter-api/src/typed/table_versions/frame_step.rs"]
mod frame_step;

mod laws;

fn main() {}

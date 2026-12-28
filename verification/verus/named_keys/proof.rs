#![feature(proc_macro_hygiene)]

extern crate self as rtdb_domain;
extern crate self as rtdb_schema;
pub mod typed_tables { pub use crate::table_name; }

extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
#[path = "../../../rust/crates/storage-encoding/src/identity_order.rs"]
pub mod identity_order;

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
pub mod coord { pub use crate::database::{DatabaseId, Version}; }
#[path = "../../../rust/crates/storage-encoding/src/id/table.rs"]
mod table;
pub mod id { pub use crate::table::TableRef; }
#[path = "../../../rust/crates/storage-encoding/src/key_id/stored.rs"]
pub mod key_id;
#[path = "../../../rust/crates/value/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/value/src/timestamp_order.rs"]
pub mod timestamp_order;
#[path = "../../../rust/crates/storage-encoding/src/tighter_limit.rs"]
pub mod tighter_limit;
#[path = "../../../rust/crates/cell-membership/src/membership/snapshot_step.rs"]
pub mod snapshot_step;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/scalar/src/lookup.rs"]
pub mod lookup;
#[path = "../../../rust/crates/domain/src/typed_tables/declared_name.rs"]
mod declared_name;
#[path = "../../../rust/crates/domain/src/typed_tables/table_names.rs"]
mod table_names;
#[path = "../../../rust/crates/domain/src/typed_tables/table_name.rs"]
pub mod table_name;
pub mod model { pub use crate::table_name::{self, TableName}; }
#[path = "../../../rust/crates/typed-model/src/bound/bound_key.rs"]
pub mod bound_key;

#[path = "../../../rust/crates/typed-model/src/bound/timeline/span.rs"]
pub mod span;
#[path = "../../../rust/crates/typed-model/src/bound/timeline/scan.rs"]
pub mod scan;
#[path = "../../../rust/crates/typed-model/src/bound/timeline/at_order.rs"]
pub mod at_order;

#[path = "../../../rust/crates/schema/src/seen.rs"]
mod seen;
#[path = "../../../rust/crates/query/src/judge/removals.rs"]
mod removals;
#[path = "../../../rust/crates/query/src/judge/sweep_page.rs"]
mod sweep_page;

mod laws;

fn main() {}

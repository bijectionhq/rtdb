#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_blob;
extern crate self as rtdb_unit_contract;
extern crate self as rtdb_scalar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
#[path = "../../../rust/crates/value/src/database/order.rs"]
mod database_order;

#[path = "../../../rust/crates/reclaim/src/kernel_step.rs"]
mod production;
use production as kernel_step;
#[path = "../../../rust/crates/reclaim/src/reach_walk.rs"]
mod reach_walk;

#[path = "../../../rust/crates/storage-encoding/src/object/path.rs"]
pub mod key_path;
pub mod object { pub use crate::key_path as path; }
#[path = "../../../rust/crates/unit-contract/src/key/path.rs"]
mod path;
#[path = "../../../rust/crates/unit-contract/src/key/order.rs"]
mod order;
pub use path::ObjectKey;
#[path = "../../../rust/crates/unit-contract/src/key/space.rs"]
mod space;
pub use space::FamilySpace;
pub mod key { pub use crate::path::ObjectKey; }
#[path = "../../../rust/crates/blob/src/object/gathering.rs"]
mod gathering;
pub use gathering::{Observed, ReadSince};
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::database::{DatabaseId, Version}; }

#[path = "../../../rust/crates/reclaim/src/unneeded.rs"]
mod unneeded;
#[path = "../../../rust/crates/reclaim/src/condemned.rs"]
mod condemned;
#[path = "../../../rust/crates/reclaim/src/reading_order.rs"]
mod reading_order;

mod laws;
mod link_projection;

fn main() {}

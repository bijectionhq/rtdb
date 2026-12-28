#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::{Cut, DatabaseId}, line::Version}; }
#[path = "../../../rust/crates/value/src/place/key.rs"]
mod place_key;
pub mod place { pub use crate::place_key::{row_key_spec, split_key}; }

#[path = "../../../rust/crates/typed-model/src/query/binding.rs"]
mod binding;

fn main() {}

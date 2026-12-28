#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut_line.rs"]
mod cut_line;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
use line::Lsn;
use database::Version;
mod coord {
    pub use crate::cut::Cut;
    pub use crate::database::Version;
}
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
use cut::Cut;
use database::DatabaseId;
#[path = "../../../rust/crates/storage-encoding/src/coord/basis.rs"]
mod basis;
#[path = "../../../rust/crates/storage-encoding/src/coord/terminal.rs"]
mod terminal;

#[path = "../../../rust/crates/typed-model/src/submit/incarnation.rs"]
mod incarnation;

mod laws;

fn main() {}

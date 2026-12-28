#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut_line.rs"]
mod cut_line;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
use line::{Lsn, Version};
mod coord {
    pub use crate::line::Version;
}
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
use cut::{Cut, DatabaseId};
#[path = "../../../rust/crates/storage-encoding/src/coord/basis.rs"]
mod basis;
#[path = "../../../rust/crates/storage-encoding/src/coord/terminal.rs"]
mod terminal;

mod laws;

fn main() {}

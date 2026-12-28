#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut_line.rs"]
mod cut_line;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
use line::{Lsn, Version};
#[path = "../../../rust/crates/storage-encoding/src/coord/terminal.rs"]
mod terminal;

mod laws;

fn main() {}

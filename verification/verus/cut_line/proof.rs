#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/coord/cut_line.rs"]
mod cut_line;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
use line::{Lsn, Version};
#[path = "../../../rust/crates/value/src/coord/terminal.rs"]
mod terminal;

mod laws;

fn main() {}

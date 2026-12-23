#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/coord/cut_line.rs"]
mod cut_line;

mod laws;

fn main() {}

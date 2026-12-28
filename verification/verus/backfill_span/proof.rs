#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut_line.rs"]
mod cut_line;
#[path = "../../../rust/crates/plan/src/backfill_span.rs"]
mod backfill_span;

mod laws;

fn main() {}

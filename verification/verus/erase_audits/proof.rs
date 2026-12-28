#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/members.rs"]
pub mod members;
pub mod algebra { pub use crate::members; }

#[path = "../../../rust/crates/erasure/src/audits.rs"]
mod audits;

mod laws;

fn main() {}

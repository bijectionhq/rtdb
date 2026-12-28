#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_blob;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/blob/src/object/gathering.rs"]
mod gathering;
pub use gathering::{Observed, ReadSince};
#[path = "../../../rust/crates/storage-encoding/src/algebra/members.rs"]
pub mod members;
pub mod algebra { pub use crate::members; }

#[path = "../../../rust/crates/reclaim/src/reading_order.rs"]
mod reading_order;
#[path = "../../../rust/crates/reclaim/src/outside_step.rs"]
mod outside_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/joins.rs"]
mod joins;

#[path = "../../../rust/crates/gc/src/reach_step.rs"]
mod reach_step;

mod laws;

fn main() {}

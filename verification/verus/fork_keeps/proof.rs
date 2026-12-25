#![feature(proc_macro_hygiene)]

extern crate self as rtdb_blob;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/reclaim/src/kernel_step.rs"]
mod production;
#[path = "../../../rust/crates/blob/src/object/gathering.rs"]
mod gathering;
pub use gathering::{Observed, ReadSince};
#[path = "../../../rust/crates/reclaim/src/reading_order.rs"]
mod reading_order;
#[path = "../../../rust/crates/lineage/src/lineage/membership.rs"]
mod membership;

mod laws;

fn main() {}

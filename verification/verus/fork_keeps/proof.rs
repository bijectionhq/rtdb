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
#[path = "../../../rust/crates/unit-store/src/lineage/membership.rs"]
mod membership;
#[path = "../../../rust/crates/unit-store/src/lineage/birth_edge.rs"]
mod birth_edge;
#[path = "../../../rust/crates/reclaim/src/counted_roots.rs"]
mod counted_roots;

mod laws;

fn main() {}

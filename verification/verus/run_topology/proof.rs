#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns an instant.
extern crate self as rtdb_value;

pub mod timestamp {
    pub struct Timestamp(pub i64);
}

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format/src/run_index/one_parent.rs"]
mod one_parent;

#[path = "../../../rust/crates/format/src/run_index/page_leaves.rs"]
mod page_leaves;

#[path = "../../../rust/crates/format/src/run_index/prefix.rs"]
mod prefix;

#[path = "../../../rust/crates/format/src/run_index/topology.rs"]
mod topology;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/origin.rs"]
mod origin;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/root_evidence.rs"]
mod root_evidence;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/root_identity.rs"]
mod root_identity;

mod laws;

fn main() {}

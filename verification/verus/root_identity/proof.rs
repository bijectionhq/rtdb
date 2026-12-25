#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/durable_roots/root_evidence.rs"]
mod root_evidence;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/root_identity.rs"]
mod root_identity;

mod laws;

fn main() {}

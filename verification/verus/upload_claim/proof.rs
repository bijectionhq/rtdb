#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erasure/src/passes/erasure/upload_claim.rs"]
mod upload_claim;

#[path = "../../../rust/crates/erasure/src/passes/collection/rooted/custody.rs"]
mod custody;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;
#[path = "../../../rust/crates/frame-evidence/src/commit_proof_step.rs"]
mod commit_proof_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/movement_w29_step.rs"]
mod movement_w29_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/decisions/decisions_w29_step.rs"]
mod decisions_w29_step;

mod laws;

fn main() {}

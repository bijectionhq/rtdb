#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/history/src/admission/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/history/src/proof_w45_step.rs"]
mod proof_w45_step;

#[path = "../../../rust/crates/history/src/proto/wire.rs"]
mod wire;

#[path = "../../../rust/crates/history/src/proto/restore_scope_change.rs"]
mod restore_scope_change;

mod laws;

fn main() {}

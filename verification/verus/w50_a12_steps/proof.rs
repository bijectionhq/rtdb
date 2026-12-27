#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/erasure/src/passes/collection/erase_retirement/erase_retirement_w50_step.rs"]
mod erase_retirement_w50_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/root_objects/root_objects_w50_step.rs"]
mod root_objects_w50_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/unrooted_uploads/unrooted_uploads_w50_step.rs"]
mod unrooted_uploads_w50_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/audit/audit_w50_step.rs"]
mod audit_w50_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/patch/patch_w50_step.rs"]
mod patch_w50_step;

mod laws;

fn main() {}

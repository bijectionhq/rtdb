#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/audit/audit_step.rs"]
mod audit_step;
#[path = "../../../rust/crates/fold-persisted/src/sections/catalog/catalog_step.rs"]
mod catalog_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/patch/patch_step.rs"]
mod patch_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/checkpoint_step.rs"]
mod checkpoint_step;
#[path = "../../../rust/crates/database/src/feeds/adapter_read/plan_page_step.rs"]
mod plan_page_step;

#[path = "../../../rust/crates/value/src/keyed_step.rs"]
mod keyed_step;

mod laws;

fn main() {}

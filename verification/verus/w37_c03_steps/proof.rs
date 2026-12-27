#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/error/storage/storage_step.rs"]
mod storage_step;
#[path = "../../../rust/crates/derivation/src/lifecycle/lifecycle_w37_step.rs"]
mod lifecycle_w37_step;
#[path = "../../../rust/crates/derivation/src/custody/custody_w37_step.rs"]
mod custody_w37_step;

mod laws;

fn main() {}

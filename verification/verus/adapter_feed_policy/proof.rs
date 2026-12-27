#![feature(proc_macro_hygiene)]

extern crate self as rtdb_domain;
#[path = "../../../rust/crates/domain/src/liveness.rs"]
pub mod liveness;

#[path = "../../../rust/crates/adapter-feeds/src/feeds/change_policy.rs"]
mod change_policy;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_read/read_policy.rs"]
mod read_policy;
#[path = "../../../rust/crates/typed-engine/src/storage/batch/batch_step.rs"]
mod batch_step;

fn main() {}

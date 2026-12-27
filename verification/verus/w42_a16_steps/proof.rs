#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/status/storage/storage_w42_step.rs"]
mod storage_w42_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_read/adapter_read_w42_step.rs"]
mod adapter_read_w42_step;

#[path = "../../../rust/crates/adapter-services/src/protocol/status/status_step.rs"]
mod status_step;

mod laws;

fn main() {}

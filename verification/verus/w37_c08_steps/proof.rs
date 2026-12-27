#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/keeper/read_keys/read_keys_step.rs"]
mod read_keys_step;
#[path = "../../../rust/crates/served/src/served/journal/journal_step.rs"]
mod journal_step;
#[path = "../../../rust/crates/adapter-api/src/status/storage/storage_step.rs"]
mod storage_step;

mod laws;

fn main() {}

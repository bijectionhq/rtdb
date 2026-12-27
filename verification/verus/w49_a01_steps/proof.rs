#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/log/src/staging_w49_step.rs"]
mod staging_w49_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/replay/replay_w49_step.rs"]
mod replay_w49_step;

mod laws;

fn main() {}

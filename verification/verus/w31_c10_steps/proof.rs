#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/replay/replay_w31_step.rs"]
mod replay_w31_step;
#[path = "../../../rust/crates/trust/src/capability/capability_w31_step.rs"]
mod capability_w31_step;

mod laws;

fn main() {}

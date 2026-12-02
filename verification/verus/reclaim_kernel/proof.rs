#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim/src/decision.rs"]
mod production;

#[path = "../../../rust/crates/storage/src/remote_version_step.rs"]
mod provider_version;

mod laws;
mod provider_laws;

fn main() {}

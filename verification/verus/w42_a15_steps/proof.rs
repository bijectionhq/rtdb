#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/status/received/received_w42_step.rs"]
mod received_w42_step;

#[path = "../../../rust/crates/domain/src/pause/pause_step.rs"]
mod pause_step;
#[path = "../../../rust/crates/typed-model/src/bound/bound_step.rs"]
mod bound_step;

mod laws;

fn main() {}

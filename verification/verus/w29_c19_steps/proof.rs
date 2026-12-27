#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/writer/writer_w29_step.rs"]
mod writer_w29_step;
#[path = "../../../rust/crates/typed-memory/src/memory/decided/decided_w29_step.rs"]
mod decided_w29_step;
#[path = "../../../rust/crates/session/src/settings/settings_w29_step.rs"]
mod settings_w29_step;
#[path = "../../../rust/crates/domain/src/typed_tables/erase_w29_step.rs"]
mod erase_w29_step;

mod laws;

fn main() {}

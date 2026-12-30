#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/embedded/src/site/image_turn_step.rs"]
mod image_turn_step;
#[path = "../../../rust/crates/embedded/src/site/site_step.rs"]
mod site_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/decisions/decisions_w32_step.rs"]
mod decisions_w32_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_read/adapter_read_w32_step.rs"]
mod adapter_read_w32_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/replay/replay_w32_step.rs"]
mod replay_w32_step;

mod laws;

fn main() {}

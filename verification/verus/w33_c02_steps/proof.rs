#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/local-log/src/log/log_w33_step.rs"]
mod log_w33_step;
#[path = "../../../rust/crates/writer/src/pipeline/bound_seed_w33_step.rs"]
mod bound_seed_w33_step;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/durable_roots_w33_step.rs"]
mod durable_roots_w33_step;
#[path = "../../../rust/crates/typed-memory/src/memory/memory_w33_step.rs"]
mod memory_w33_step;

mod laws;

fn main() {}

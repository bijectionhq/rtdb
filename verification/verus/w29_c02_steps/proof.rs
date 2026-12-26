#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/feed_coverage_step.rs"]
mod feed_coverage_step;
#[path = "../../../rust/crates/value/src/scalar_list_w29_step.rs"]
mod scalar_list_w29_step;
#[path = "../../../rust/crates/typed-memory/src/memory/purge_w29_step.rs"]
mod purge_w29_step;
#[path = "../../../rust/crates/typed-memory/src/durable_w29_step.rs"]
mod durable_w29_step;
#[path = "../../../rust/crates/pg-codec/src/output_w29_step.rs"]
mod output_w29_step;

mod laws;

fn main() {}

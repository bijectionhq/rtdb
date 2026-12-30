#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/feed_coverage_step.rs"]
mod feed_coverage_step;
#[path = "../../../rust/crates/storage-encoding/src/scalar_list_w29_step.rs"]
mod scalar_list_w29_step;
#[path = "../../../rust/crates/pgwire/src/codec/output_w29_step.rs"]
mod output_w29_step;

mod laws;

fn main() {}

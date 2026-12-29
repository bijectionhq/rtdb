#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/fold-persisted/src/durable_roots_w50_step.rs"]
mod durable_roots_w50_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/codec_w50_step.rs"]
mod codec_w50_step;
#[path = "../../../rust/crates/fold-persisted/src/history/fork_child_w50_step.rs"]
mod fork_child_w50_step;
#[path = "../../../rust/crates/fold-persisted/src/history/lineage_mask_w50_step.rs"]
mod lineage_mask_w50_step;
#[path = "../../../rust/crates/fold-persisted/src/history/staging/body_w50_step.rs"]
mod body_w50_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/flush_cut/cut_step.rs"]
mod cut_step;
#[path = "../../../rust/crates/dr-export/src/image_export/export_step.rs"]
mod export_step;
#[path = "../../../rust/crates/dr-export/src/image_export/cut_step.rs"]
mod image_cut;

#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/codec/codec_step.rs"]
mod codec_step;

#[path = "../../../rust/crates/fold-persisted/src/erasure/event_step.rs"]
mod event_step;

mod laws;

fn main() {}

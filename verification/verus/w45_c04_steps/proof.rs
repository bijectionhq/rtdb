#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/data/service/feed_codec/feed_codec_w45_step.rs"]
mod feed_codec_w45_step;

#[path = "../../../rust/crates/format/src/batch_ipc/slice/slice_w45_step.rs"]
mod slice_w45_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/floors/floors_step.rs"]
mod floors_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/frames/frames_step.rs"]
mod frames_step;
#[path = "../../../rust/crates/tx/src/index_derive/derive_step.rs"]
mod derive_step;
#[path = "../../../rust/crates/value/src/codec/codec_step.rs"]
mod codec_step;
#[path = "../../../rust/crates/fold-persisted/src/sections/sections_step.rs"]
mod sections_step;
#[path = "../../../rust/crates/maintenance/src/merge/input_io/input_step.rs"]
mod input_step;

mod laws;

fn main() {}

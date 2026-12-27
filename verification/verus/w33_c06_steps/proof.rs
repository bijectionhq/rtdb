#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/local-log/src/images/images_step.rs"]
mod images_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/erasure_w33_step.rs"]
mod erasure_w33_step;
#[path = "../../../rust/crates/writer/src/speculation/speculation_w33_step.rs"]
mod speculation_w33_step;

mod laws;

fn main() {}

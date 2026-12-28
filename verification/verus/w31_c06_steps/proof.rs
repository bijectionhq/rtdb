#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/memory/reads/reads_w31_step.rs"]
mod reads_w31_step;
#[path = "../../../rust/crates/query/src/sections/read/read_w31_step.rs"]
mod read_w31_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/writer_w31_step.rs"]
mod writer_w31_step;

mod laws;

fn main() {}

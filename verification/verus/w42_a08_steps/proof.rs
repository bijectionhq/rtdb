#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/pool_signer/pool_signer_w42_step.rs"]
mod pool_signer_w42_step;
#[path = "../../../rust/crates/typed-memory/src/durable/writer/writer_w42_step.rs"]
mod writer_w42_step;

mod laws;

fn main() {}

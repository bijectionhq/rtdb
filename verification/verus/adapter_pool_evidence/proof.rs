#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/pool_step.rs"]
mod pool_step;

#[path = "../../../rust/crates/adapter-api/src/evidence/fork_discard/route.rs"]
mod route;

mod laws;

fn main() {}

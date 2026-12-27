#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/wire/src/analytical_w46_step.rs"]
mod analytical_w46_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/interests_w46_step.rs"]
mod interests_w46_step;

mod laws;

fn main() {}

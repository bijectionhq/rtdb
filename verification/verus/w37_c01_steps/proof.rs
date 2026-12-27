#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/embedded/src/registered/registered_step.rs"]
mod registered_step;
#[path = "../../../rust/crates/adapter-api/src/typed/submit_refusal/submit_refusal_w37_step.rs"]
mod submit_refusal_w37_step;

mod laws;

fn main() {}

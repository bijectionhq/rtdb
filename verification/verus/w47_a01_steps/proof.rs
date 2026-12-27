#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/blob/src/provider/provider_w47_step.rs"]
mod provider_w47_step;
#[path = "../../../rust/crates/outbound/src/errors/errors_w47_step.rs"]
mod errors_w47_step;

mod laws;

fn main() {}

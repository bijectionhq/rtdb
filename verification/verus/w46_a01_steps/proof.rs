#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/trust/src/authorization/authorization_w46_step.rs"]
mod authorization_w46_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/birth/birth_w46_step.rs"]
mod birth_w46_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/client/src/answers/answers_w40_step.rs"]
mod answers_w40_step;
#[path = "../../../rust/crates/host/src/runtime/runtime_w50_step.rs"]
mod runtime_w50_step;

mod laws;

fn main() {}

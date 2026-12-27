#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/cell/src/lifecycle/desk/admission/admission_w49_step.rs"]
mod admission_w49_step;
#[path = "../../../rust/crates/embedded/src/scrub/offline/offline_w49_step.rs"]
mod offline_w49_step;

mod laws;

fn main() {}

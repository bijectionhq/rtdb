#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/root/root_w43_step.rs"]
mod root_w43_step;

#[path = "../../../rust/crates/log/src/scope_step.rs"]
mod scope_step;

mod laws;

fn main() {}

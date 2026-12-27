#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/wire/src/status/plain/plain_step.rs"]
mod plain_step;
#[path = "../../../rust/crates/typed-model/src/submit/sorts.rs"]
mod sorts;

mod laws;

fn main() {}

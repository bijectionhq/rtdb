#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/codec-derive/src/lib_w42_step.rs"]
mod lib_w42_step;

#[path = "../../../rust/crates/log/src/database_scope/database_scope_w31_step.rs"]
mod database_scope_w31_step;
#[path = "../../../rust/crates/log/src/deadline/append_step.rs"]
mod append_step;

#[path = "../../../rust/crates/log/src/scope_step.rs"]
mod scope_step;

mod laws;

fn main() {}

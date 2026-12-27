#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/typed-model/src/erase/row_ends.rs"]
mod row_ends;
use row_ends::ShownEnd;

#[path = "../../../rust/crates/erasure/src/passes/erasure/expiry_names/expiry_names_w46_step.rs"]
mod expiry_names_w46_step;

mod laws;

fn main() {}

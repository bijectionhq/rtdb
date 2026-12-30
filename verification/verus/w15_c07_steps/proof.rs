#![feature(proc_macro_hygiene)]

#[path = "../../../datum/geometry/src/predicates/prepared/prepared_step.rs"]
mod prepared_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/pages/pages_step.rs"]
mod pages_step;
#[path = "../../../rust/crates/storage-encoding/src/array_text/array_text_step.rs"]
mod array_text_step;
#[path = "../../../rust/crates/pgwire/src/codec/text/text_step.rs"]
mod text_step;

mod laws;

fn main() {}

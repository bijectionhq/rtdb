#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/predicates/prepared/prepared_step.rs"]
mod prepared_step;
#[path = "../../../rust/crates/cell/src/head_access/row_deadlines/row_deadlines_step.rs"]
mod row_deadlines_step;
#[path = "../../../rust/crates/typed-memory/src/memory/engine_step.rs"]
mod engine_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/pages/pages_step.rs"]
mod pages_step;
#[path = "../../../rust/crates/value/src/array_text/array_text_step.rs"]
mod array_text_step;
#[path = "../../../rust/crates/pg-codec/src/text/text_step.rs"]
mod text_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/timeline_segments/segments_step.rs"]
mod segments_step;
#[path = "../../../rust/crates/format-keys/src/derived_step.rs"]
mod derived_step;
#[path = "../../../rust/crates/schema-vocab/src/index_declaration/index_declaration_step.rs"]
mod index_declaration_step;
#[path = "../../../rust/crates/schema-vocab/src/index_declaration/names.rs"]
mod names;
#[path = "../../../rust/crates/keys/src/memory/memory_step.rs"]
mod memory_step;
#[path = "../../../rust/crates/format/src/parquet/schema/schema_step.rs"]
mod schema_step;
#[path = "../../../rust/crates/query/src/operators/apply/apply_step.rs"]
mod apply_step;
#[path = "../../../rust/crates/query/src/open_columns/operators_step.rs"]
mod operators_step;

mod laws;

fn main() {}

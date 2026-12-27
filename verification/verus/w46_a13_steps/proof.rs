#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/value/src/pg_type/pg_type_step.rs"]
mod pg_type_step;
use pg_type_step::PgType;

#[path = "../../../rust/crates/pg-codec/src/text_w46_step.rs"]
mod text_w46_step;
#[path = "../../../rust/crates/fold-persisted/src/history/index_rows_w46_step.rs"]
mod index_rows_w46_step;
#[path = "../../../rust/crates/typed-model/src/purge_w46_step.rs"]
mod purge_w46_step;

#[path = "../../../rust/crates/typed-memory/src/memory/predecessor_w46_step.rs"]
mod predecessor_w46_step;

mod laws;

fn main() {}

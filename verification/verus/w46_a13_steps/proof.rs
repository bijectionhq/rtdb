#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/storage-encoding/src/pg_type/pg_type_step.rs"]
mod pg_type_step;
use pg_type_step::PgType;

#[path = "../../../rust/crates/pgwire/src/codec/text_w46_step.rs"]
mod text_w46_step;
#[path = "../../../rust/crates/fold-persisted/src/history/index_rows_w46_step.rs"]
mod index_rows_w46_step;

mod laws;

fn main() {}

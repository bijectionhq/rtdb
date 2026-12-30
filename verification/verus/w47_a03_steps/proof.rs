#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/storage-encoding/src/pg_type/pg_type_step.rs"]
mod pg_type_step;
use pg_type_step::PgType;

#[path = "../../../rust/crates/pgwire/src/codec/text/column_step.rs"]
mod column_step;
#[path = "../../../rust/crates/pgwire/src/codec/text/column_w47_step.rs"]
mod column_w47_step;

mod laws;

fn main() {}

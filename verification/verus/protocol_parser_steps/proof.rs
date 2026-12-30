#![feature(proc_macro_hygiene)]

extern crate self as rtdb_lang;
extern crate self as rtdb_sql_syntax;

#[path = "../../../rust/crates/sql-syntax/src/date_time_field.rs"]
pub mod ast;
#[path = "../../../rust/crates/lang/src/interval_field.rs"]
mod interval_field;
pub use interval_field::IntervalField;

#[path = "../../../rust/crates/text-epochs/src/epochs_step.rs"]
mod epochs_step;
#[path = "../../../rust/crates/xtql/src/xtql_step.rs"]
mod xtql_step;
#[path = "../../../rust/crates/storage-encoding/src/pg_type/pg_type_step.rs"]
mod pg_type_step;
#[path = "../../../rust/crates/storage-encoding/src/temporal_text/interval_step.rs"]
mod interval_step;
#[path = "../../../rust/crates/pgwire/src/codec/codec_step.rs"]
mod codec_step;
#[path = "../../../rust/crates/flight-sql/src/flight_step.rs"]
mod flight_step;
#[path = "../../../rust/crates/sql/src/sql_step.rs"]
mod sql_step;

mod laws;

fn main() {}

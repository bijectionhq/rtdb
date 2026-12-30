#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/cells_step.rs"]
mod cells_step;
#[path = "../../../rust/crates/flight-sql/src/auth_step.rs"]
mod auth_step;
#[path = "../../../rust/crates/storage-encoding/src/pg_type/pg_type_step.rs"]
mod pg_type_step;
#[path = "../../../rust/crates/pgwire/src/codec/bind_step.rs"]
mod bind_step;

use pg_type_step::PgType;

mod laws;

fn main() {}

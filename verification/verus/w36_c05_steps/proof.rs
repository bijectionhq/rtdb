#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/release_evidence/listed_retirement_step.rs"]
mod listed_retirement_step;
#[path = "../../../rust/crates/value/src/pg_type/pg_type_step.rs"]
mod pg_type_step;
#[path = "../../../rust/crates/pg-codec/src/argument_step.rs"]
mod argument_step;
#[path = "../../../rust/crates/session/src/connection/attached_session/attached_session_step.rs"]
mod attached_session_step;
#[path = "../../../rust/crates/writer-retention/src/retention/retention_w36_step.rs"]
mod retention_w36_step;

use pg_type_step::PgType;

mod laws;

fn main() {}

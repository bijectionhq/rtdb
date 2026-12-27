#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/operators/query/resumable/resumable_step.rs"]
mod resumable_step;
#[path = "../../../rust/crates/fold-persisted/src/history/reservation/reservation_step.rs"]
mod reservation_step;
#[path = "../../../rust/crates/sql-syntax/src/lexer/lexer_step.rs"]
mod lexer_step;
#[path = "../../../rust/crates/adapter-api/src/message_step.rs"]
mod message_step;
#[path = "../../../rust/crates/fold-persisted/src/census/census_step.rs"]
mod census_step;
#[path = "../../../rust/crates/query-operators/src/keys/equality/equality_step.rs"]
mod equality_step;

#[path = "../../../rust/crates/adapter-api/src/evidence/retired_wire_step.rs"]
mod retired_wire_step;

mod laws;

fn main() {}

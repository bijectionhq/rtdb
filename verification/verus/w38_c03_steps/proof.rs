#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/domain/src/pool/roster/roster_step.rs"]
mod roster_step;
#[path = "../../../rust/crates/adapter-api/src/typed/append/append_w38_step.rs"]
mod append_w38_step;
#[path = "../../../rust/crates/tx/src/transact/decide/sql_indexes/sql_indexes_step.rs"]
mod sql_indexes_step;
#[path = "../../../rust/crates/typed-memory/src/memory/ancestry/ancestry_step.rs"]
mod ancestry_step;

mod laws;

fn main() {}

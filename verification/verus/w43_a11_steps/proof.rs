#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/resolve/src/resolver/transaction_sql_w43_step.rs"]
mod transaction_sql_w43_step;
#[path = "../../../rust/crates/tx/src/index_settlement_w43_step.rs"]
mod index_settlement_w43_step;
#[path = "../../../rust/crates/storage-encoding/src/cbor_record_w43_step.rs"]
mod cbor_record_w43_step;

mod laws;

fn main() {}

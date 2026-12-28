#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_store;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/storage-encoding/src/keyed.rs"]
pub mod keyed;
#[path = "../../../rust/crates/erase-ledger/src/purge_archive/log_census.rs"]
mod log_census;
#[path = "../../../rust/crates/erase-ledger/src/purge_archive/receipt_step.rs"]
mod step;

mod laws;

fn main() {}

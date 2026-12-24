#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/erase-ledger/src/purge_archive/receipt_step.rs"]
mod step;
#[path = "../../../rust/crates/erasure/src/passes/collection/last_word/word.rs"]
mod word;

mod laws;

fn main() {}

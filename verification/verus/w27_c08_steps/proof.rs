#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/storage-encoding/src/index_key/ranges_step.rs"]
mod ranges_step;
#[path = "../../../rust/crates/cell/src/maintenance/due_runner/tenure_step.rs"]
mod tenure_step;
#[path = "../../../rust/crates/fold-persisted/src/typed_cell_step.rs"]
mod typed_cell_step;
#[path = "../../../rust/crates/tx-contract/src/transaction_api/submission_step.rs"]
mod submission_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_domain;
extern crate self as rtdb_trust;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/error/key.rs"]
pub mod error;
#[path = "../../../rust/crates/trust/src/rights/set.rs"]
pub mod rights;
#[path = "../../../rust/crates/session/src/admission/session_access.rs"]
mod session_access;
#[path = "../../../rust/crates/session/src/caller/binding.rs"]
mod binding;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/domain/src/retry_identity/ledger.rs"]
mod retry_identity;
#[path = "../../../rust/crates/session/src/txn/budget.rs"]
mod budget;
#[path = "../../../rust/crates/session/src/txn/client_step.rs"]
mod client_step;
#[path = "../../../rust/crates/session/src/txn/key_step.rs"]
mod key_step;

fn main() {}

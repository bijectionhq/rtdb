#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
mod identity;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord {
    pub use crate::{identity::DatabaseId, line::{Lsn, WriterEpoch}};
}

#[path = "../../../rust/crates/served/src/served/ledger/rows.rs"]
mod rows;
#[path = "../../../rust/crates/served/src/served/ledger/codec.rs"]
mod codec;

#[path = "../../../rust/crates/client/src/answers/answers_step.rs"]
mod answers_step;
#[path = "../../../rust/crates/domain/src/retry_identity/idempotency/idempotency_step.rs"]
mod idempotency_step;

mod laws;

fn main() {}

#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
#[path = "../../../rust/crates/value/src/database/order.rs"]
mod database_order;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::WriterEpoch, database::Version};
}

#[path = "../../../rust/crates/fold-persisted/src/live/coverage.rs"]
mod coverage;

#[path = "../../../rust/crates/fold-persisted/src/durable_roots/publication/stored.rs"]
mod stored;

#[path = "../primary_walk/page_statement.rs"]
mod page_statement;

#[path = "../../../rust/crates/tx/src/transact/judged.rs"]
mod judged;

#[path = "../../../rust/crates/fold-persisted/src/head/rewritten_step.rs"]
mod rewritten_step;

mod laws;
mod written;

fn main() {}

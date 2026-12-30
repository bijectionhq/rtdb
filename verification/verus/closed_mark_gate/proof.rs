#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_store;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
#[path = "../../../rust/crates/value/src/database/order.rs"]
pub mod database_order;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
mod join;
pub mod algebra {
    pub(crate) use crate::join;
}
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::DatabaseId, line::WriterEpoch, database::Version};
}

#[path = "../../../rust/crates/erase-ledger/src/mark_step.rs"]
mod mark_step;
#[path = "../../../rust/crates/erase-ledger/src/masking_mark/decision.rs"]
mod decision;
#[path = "../../../rust/crates/erase-ledger/src/masking_mark/register_step.rs"]
mod register_step;
#[path = "../../../rust/crates/unit-store/src/lineage/fork_fence/drain_step.rs"]
mod drain_step;

mod laws;

fn main() {}

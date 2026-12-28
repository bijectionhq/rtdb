#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
pub mod time_unit;
#[path = "../../../rust/crates/value/src/logical/scalar_type.rs"]
pub mod scalar_type;
pub mod logical {
    pub use crate::{scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit};
}
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
pub mod index_key;

#[path = "../../../rust/crates/typed-model/src/seen.rs"]
mod seen;
#[path = "../../../rust/crates/typed-model/src/model/charge.rs"]
mod charge;

#[path = "../../../rust/crates/typed-memory/src/durable/local_step.rs"]
mod local_step;
#[path = "../../../rust/crates/fold-persisted/src/history/schema_step.rs"]
mod schema_step;
#[path = "../../../rust/crates/ipc/src/arrow_tail.rs"]
mod arrow_tail;
#[path = "../../../rust/crates/format/src/ipc/pages_step.rs"]
mod pages_step;
#[path = "../../../rust/crates/writer/src/pipeline/backup_step.rs"]
mod backup_step;
#[path = "../../../rust/crates/keys/src/service_step.rs"]
mod service_step;

mod laws;

fn main() {}

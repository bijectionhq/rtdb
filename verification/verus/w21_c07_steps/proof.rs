#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_storage_encoding;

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
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::DatabaseId, line::Version}; }
#[path = "../../../rust/crates/value/src/id/table.rs"]
mod table;
pub mod id { pub use crate::table::TableRef; }
#[path = "../../../rust/crates/storage-encoding/src/key_id/stored.rs"]
pub mod key_id;
#[path = "../../../rust/crates/value/src/lawful_keys.rs"]
mod value_keys;
#[path = "../../../rust/crates/storage-encoding/src/lawful_keys.rs"]
mod storage_keys;
pub mod lawful_keys {
    pub use crate::storage_keys::databases_are_ordered;
    pub use crate::value_keys::lawful_through;
}
pub mod hash { pub type Digest = [u8; 32]; }

#[path = "../../../rust/crates/typed-model/src/owner_counter/actor.rs"]
mod actor;
#[path = "../../../rust/crates/typed-model/src/owner_counter/address.rs"]
pub mod address;
#[path = "../../../rust/crates/typed-model/src/owner_counter/admission.rs"]
mod counter_admission;

#[path = "../../../rust/crates/cell-registers/src/records/drop/drop_step.rs"]
mod drop_step;
#[path = "../../../rust/crates/eval/src/run/column/nested/nested_step.rs"]
mod nested_step;
#[path = "../../../rust/crates/query-operators/src/flat_keys/flat_keys_step.rs"]
mod flat_keys_step;
#[path = "../../../rust/crates/query-operators/src/sort/order_step.rs"]
mod order_step;
#[path = "../../../rust/crates/query-operators/src/sort/sort_step.rs"]
mod sort_step;
#[path = "../../../rust/crates/identity/src/trust/trust_step.rs"]
mod trust_step;

mod laws;

fn main() {}

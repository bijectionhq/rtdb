#![feature(proc_macro_hygiene)]

extern crate self as rtdb_domain;
extern crate self as rtdb_tx_contract;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
mod text_order;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
pub mod ordered;
#[path = "../../../rust/crates/storage-encoding/src/index_key/component.rs"]
pub mod component;
pub mod index_key {
    pub use crate::bound::*;
    pub use crate::component::{component_is_its_form, component_of, component_read_back, split_ordered_component};
    pub use crate::ordered::{ordered_bytes, ordered_spec};
}

#[path = "../../../rust/crates/storage-encoding/src/row_key/key.rs"]
mod key;
#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
mod bound;
#[path = "../../../rust/crates/storage-encoding/src/row_key/range.rs"]
mod range;
#[path = "../../../rust/crates/cell-registers/src/founder_declaration/founder_authority_step.rs"]
mod founder_authority_step;
#[path = "../../../rust/crates/domain/src/stale_work.rs"]
pub mod stale_work;
#[path = "../../../rust/crates/effects/src/effects_step.rs"]
mod effects_step;
#[path = "../../../rust/crates/lang/src/context/wall_step.rs"]
mod wall_step;
#[path = "../../../rust/crates/fold-persisted/src/history/owner_counters_step.rs"]
mod owner_counters_step;
#[path = "../../../rust/crates/tx/src/transact/decide/resolve_step.rs"]
mod resolve_step;
#[path = "../../../rust/crates/storage-encoding/src/row_key_step.rs"]
mod row_key_step;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/calendar/civil_date.rs"]
pub mod civil_date;
#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;
pub mod calendar {
    #[cfg(verus_keep_ghost)]
    pub use crate::civil_date::in_calendar;
}
pub mod logical {
    pub use crate::time_unit::TimeUnit;
    #[cfg(verus_keep_ghost)]
    pub use crate::time_unit::units;
}
#[path = "../../../rust/crates/storage-encoding/src/coercion.rs"]
pub mod coercion;
#[path = "../../../rust/crates/value/src/errors_step.rs"]
mod errors_step;

mod laws;

fn main() {}

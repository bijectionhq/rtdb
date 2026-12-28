#![feature(proc_macro_hygiene)]

extern crate self as rtdb_tx_contract;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
mod text_order;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/value/src/place/key.rs"]
mod key;
#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
mod index_key;
#[path = "../../../rust/crates/value/src/place/range.rs"]
mod range;
#[path = "../../../rust/crates/value/src/place/selector.rs"]
mod selector;
#[path = "../../../rust/crates/cell-registers/src/founder_declaration/founder_authority_step.rs"]
mod founder_authority_step;
#[path = "../../../rust/crates/domain/src/stale_work.rs"]
mod stale_work;
#[path = "../../../rust/crates/effects/src/effects_step.rs"]
mod effects_step;
#[path = "../../../rust/crates/lang/src/context/wall_step.rs"]
mod wall_step;
#[path = "../../../rust/crates/fold-persisted/src/history/owner_counters_step.rs"]
mod owner_counters_step;
#[path = "../../../rust/crates/tx/src/transact/decide/resolve_step.rs"]
mod resolve_step;
#[path = "../../../rust/crates/value/src/place_step.rs"]
mod place_step;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/calendar/civil_date.rs"]
pub mod civil_date;
#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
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
#[path = "../../../rust/crates/value/src/coercion.rs"]
pub mod coercion;
#[path = "../../../rust/crates/value/src/errors_step.rs"]
mod errors_step;

mod laws;

fn main() {}

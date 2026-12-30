#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
#[path = "../../../rust/crates/value/src/errors/admission.rs"]
pub mod admission;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
use kind::Overload;
#[path = "../../../rust/crates/value/src/error_w43_step.rs"]
mod error_w43_step;
#[path = "../../../rust/crates/value/src/error_w46_step.rs"]
mod error_w46_step;
#[path = "../../../rust/crates/value/src/error/names.rs"]
mod names;
use names::ROW_PAGE_UNBOUNDED;
#[path = "../../../rust/crates/value/src/error/same_kind.rs"]
mod same_kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
pub mod error {
    pub use crate::{anomaly::{Anomaly, Result}, code::{Code, one_code}};
    pub use crate::public;
    pub use crate::kind::*;
    pub(crate) use crate::same_kind;
}

#[path = "../../../rust/crates/value/src/error/code.rs"]
mod code;

extern crate self as rtdb_value;
extern crate self as serde_json;
mod carried;
pub use carried::Value;

#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/value/src/error/reading.rs"]
mod reading;
#[path = "../../../rust/crates/value/src/error/key.rs"]
mod key;
#[path = "../../../rust/crates/value/src/error/diagnostics.rs"]
mod diagnostics;
#[path = "../../../rust/crates/value/src/error/anomaly.rs"]
mod anomaly;
#[path = "../../../rust/crates/value/src/error/policy.rs"]
mod policy;
#[path = "../../../rust/crates/value/src/error/class.rs"]
mod class;
#[path = "../../../rust/crates/value/src/error/report.rs"]
mod report;
#[path = "../../../rust/crates/value/src/error/after_apply.rs"]
mod after_apply;
#[path = "../../../rust/crates/value/src/error/write_end.rs"]
mod write_end;

use after_apply::MayStand;
use anomaly::{Anomaly, Result};
use code::Code;
use diagnostics::Diagnostics;
use key::Key;
use kind::Kind;
use outcome::OutcomeEffect;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/scalar/src/key_bounds.rs"]
pub mod key_bounds;
#[path = "../../../rust/crates/storage-encoding/src/key_range.rs"]
pub mod key_range;
#[path = "../../../rust/crates/storage-encoding/src/key_range_refusal.rs"]
pub mod key_range_errors;
#[path = "../../../rust/crates/value/src/errors/temporal.rs"]
pub mod temporal_errors;
pub mod errors {
    pub use crate::admission::{INVALID_KEY_RANGE, OVERFLOW_ERROR, UNSIGNED_RANGE};
    pub use crate::temporal_errors::INVALID_DATE;
}

#[path = "../../../rust/crates/storage-encoding/src/calendar/civil_date.rs"]
pub mod calendar;
#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod logical;
#[path = "../../../rust/crates/storage-encoding/src/coercion.rs"]
pub mod coercion;
#[path = "../../../rust/crates/storage-encoding/src/errors_step.rs"]
mod errors_step;
#[path = "../../../rust/crates/storage-encoding/src/coercion_refusal.rs"]
mod coercion_errors;

#[path = "../../../rust/crates/tx-contract/src/reservation/order.rs"]
mod reservation_order;

#[path = "../../../rust/crates/cell/src/dues/ledger/ledger_step.rs"]
mod ledger_step;
#[path = "../../../rust/crates/cell/src/lifecycle/serving/peer_identity.rs"]
mod peer_identity;

#[path = "../../../rust/crates/session/src/statement_time/interruption.rs"]
mod interruption;

mod laws;

fn main() {}

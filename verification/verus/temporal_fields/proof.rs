#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as serde_json;
extern crate self as rtdb_scalar;

#[path = "../error_codes/carried.rs"]
mod carried;
pub use carried::Value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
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
pub mod same_kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
#[path = "../../../rust/crates/value/src/error/code.rs"]
pub mod code;
#[path = "../../../rust/crates/value/src/error/key.rs"]
pub mod key;
#[path = "../../../rust/crates/value/src/error/diagnostics.rs"]
pub mod diagnostics;
#[path = "../../../rust/crates/value/src/error/reading.rs"]
pub mod reading;
#[path = "../../../rust/crates/value/src/error/anomaly.rs"]
pub mod anomaly;
#[path = "../../../rust/crates/value/src/errors/temporal.rs"]
pub mod errors;

pub use code::Code;
pub use diagnostics::Diagnostics;
pub use key::Key;
pub use kind::Kind;
pub use outcome::OutcomeEffect;
pub mod error {
    pub use crate::{Code, public, same_kind};
    pub use crate::kind::*;
    pub use crate::anomaly::{Anomaly, Result, Wording};
}

#[path = "../../../rust/crates/storage-encoding/src/calendar/civil_date.rs"]
pub mod civil_date;
#[path = "../../../rust/crates/storage-encoding/src/calendar/calendar_step.rs"]
mod calendar_step;
#[path = "../../../rust/crates/storage-encoding/src/calendar/checked.rs"]
pub mod checked;
#[path = "../../../rust/crates/storage-encoding/src/zone/fixed.rs"]
pub mod fixed;

pub mod calendar {
    pub use crate::civil_date::*;
    pub use crate::checked::{CivilDateTime, months_after, months_lead, writes_pair};
    pub(crate) use crate::checked::two_digits;
}
pub mod zone { pub use crate::fixed::FixedOffset; }

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/decimal20.rs"]
pub mod decimal20;
#[path = "../../../rust/crates/storage-encoding/src/sql_time/fields.rs"]
pub mod fields;

#[path = "../../../rust/crates/storage-encoding/src/tzdb_step.rs"]
pub mod tzdb;
#[path = "../../../rust/crates/storage-encoding/src/zone/offsets.rs"]
pub mod offsets;
#[path = "../../../rust/crates/storage-encoding/src/zone/yearly.rs"]
pub mod yearly;
use fixed::overflow;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
pub mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
pub mod timestamp_order;
#[path = "../../../rust/crates/value/src/epoch_timestamp.rs"]
pub mod epoch_timestamp;
#[path = "../../../rust/crates/value/src/interval_step.rs"]
pub mod interval_step;
#[path = "../../../rust/crates/value/src/time/interval.rs"]
pub mod interval;
#[path = "../../../rust/crates/storage-encoding/src/time/log_cutoff.rs"]
pub mod log_cutoff;
#[path = "../../../rust/crates/value/src/time/admission.rs"]
pub mod admission;
#[path = "../../../rust/crates/storage-encoding/src/time/admission.rs"]
pub mod cutoff_admission;

fn main() {}

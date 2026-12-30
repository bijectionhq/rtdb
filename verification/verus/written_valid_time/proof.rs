#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as serde_json;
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
mod interval_admission;

pub mod time { pub use crate::interval::Interval; }

#[path = "../../../rust/crates/tx-contract/src/valid_time/admission.rs"]
mod admission;
#[path = "../../../rust/crates/tx-contract/src/valid_time/written.rs"]
pub mod written;

mod laws;

fn main() {}

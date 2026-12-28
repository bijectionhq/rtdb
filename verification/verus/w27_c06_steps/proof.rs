#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/instant_text/instant.rs"]
pub mod instant;
pub mod instant_text { pub use crate::instant::Instant; }
pub mod errors {
    #[derive(Clone, Copy)]
    pub struct Code;
    pub const ZONE_TIME_OVERFLOW: Code = Code;
    pub const INVALID_DATE: Code = Code;
    pub const TIME_OVERFLOW: Code = Code;
}
pub mod error {
    use vstd::prelude::*;
    pub struct Anomaly;
    pub type Result<T> = std::result::Result<T, Anomaly>;
    verus! {
    impl Anomaly {
        pub uninterp spec fn raised_by(self, code: crate::errors::Code) -> bool;
    }
    }
    impl Anomaly {
        pub fn from_code(_code: crate::errors::Code, _msg: &str) -> Self { Self }
    }
}
#[path = "../../../rust/crates/storage-encoding/src/calendar/civil_date.rs"]
pub mod civil_date;
impl civil_date::CivilDate {
    pub fn from_epoch_day(_day: i64) -> crate::error::Result<Self> { Err(crate::error::Anomaly) }
    pub fn plus_months(self, _months: i64) -> crate::error::Result<Self> { Err(crate::error::Anomaly) }
    pub fn plus_days(self, _days: i64) -> crate::error::Result<Self> { Err(crate::error::Anomaly) }
}
pub mod calendar {
    pub use crate::civil_date::*;
    use vstd::prelude::int;
    vstd::prelude::verus! {
    pub uninterp spec fn months_after(year: int, month: int, day: int, months: int) -> (int, int, int);
    pub uninterp spec fn months_lead(from: int, months: int, to: int) -> bool;
    }
}
pub fn overflow() -> crate::error::Anomaly { crate::error::Anomaly }
#[path = "../../../rust/crates/storage-encoding/src/zone/offsets.rs"]
pub mod offsets;
pub mod zone {
    pub use crate::{offsets::*, overflow};
}
#[path = "../../../rust/crates/storage-encoding/src/order/local_time.rs"]
pub mod local_time;
#[path = "../../../rust/crates/storage-encoding/src/order/key.rs"]
pub mod key;
#[path = "../../../rust/crates/storage-encoding/src/order/placed.rs"]
pub mod placed;

#[path = "../../../rust/crates/telemetry/src/metric_export/otlp/batch_step.rs"]
mod batch_step;
#[path = "../../../rust/crates/telemetry/src/metric_export/otlp/otlp_step.rs"]
mod otlp_step;
#[path = "../../../rust/crates/catalog/src/page_view/page_view_step.rs"]
mod page_view_step;
#[path = "../../../rust/crates/format/src/probe/probe_step.rs"]
mod probe_step;
#[path = "../../../rust/crates/host/src/meters/due_failures/due_failures_step.rs"]
mod due_failures_step;
#[path = "../../../rust/crates/typed-memory/src/memory/table_versions/table_versions_step.rs"]
mod table_versions_step;

mod laws;

fn main() {}

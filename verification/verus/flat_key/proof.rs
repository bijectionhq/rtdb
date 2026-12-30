#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/instant_text/instant.rs"]
pub mod instant;
#[path = "../../../rust/crates/scalar/src/native_order.rs"]
pub mod native_order;
#[path = "../../../rust/crates/scalar/src/key_order.rs"]
pub mod key_order;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/storage-encoding/src/flat_truth.rs"]
pub mod flat_truth;
#[path = "../../../rust/crates/storage-encoding/src/tree.rs"]
pub mod tree;
#[path = "../../../rust/crates/scalar/src/decimal_order.rs"]
pub mod decimal_order;
#[path = "../../../rust/crates/scalar/src/float_as_decimal.rs"]
pub mod float_as_decimal;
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
#[path = "../../../rust/crates/storage-encoding/src/order/coefficient.rs"]
pub mod coefficient;
#[path = "../../../rust/crates/storage-encoding/src/order/matching.rs"]
pub mod matching;
#[path = "../../../rust/crates/storage-encoding/src/order/placed.rs"]
pub mod placed;
#[path = "../../../rust/crates/storage-encoding/src/order/settled.rs"]
pub mod settled;
#[path = "../../../rust/crates/storage-encoding/src/order/date_order.rs"]
pub mod date_order;
#[path = "../../../rust/crates/storage-encoding/src/order/number.rs"]
pub mod number;
#[path = "../../../rust/crates/storage-encoding/src/order/node.rs"]
pub mod node;
#[path = "../../../rust/crates/storage-encoding/src/order/key_word.rs"]
pub mod key_word;
#[path = "../../../rust/crates/storage-encoding/src/gather.rs"]
pub mod gather;
pub mod instant_text { pub use crate::instant::Instant; }
pub mod order { pub use crate::{key::OrderKey, key_word::Word, local_time::TimePlace}; }

#[path = "../../../rust/crates/query/src/operators/keys/equality/equality_step.rs"]
mod equality_step;
#[path = "../../../rust/crates/query/src/operators/keys/equality/word_step.rs"]
mod word_step;

#[path = "../../../rust/crates/query/src/operators/scalar_key/flat_key.rs"]
mod flat_key;

#[path = "../../../rust/crates/query/src/operators/keys/batch/list_node.rs"]
mod list_node;

mod laws;

fn main() {}

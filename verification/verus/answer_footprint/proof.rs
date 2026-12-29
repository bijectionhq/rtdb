#![feature(proc_macro_hygiene)]

extern crate self as rtdb_index;
extern crate self as rtdb_text_epochs;
extern crate self as rtdb_value;

// A part that no checked function looks into has an opaque carrier of its own here, so each varies on its own.
pub struct Payload<const FIELD: usize>(Vec<u8>);

pub mod error {
    pub type Anomaly = crate::Payload<0>;
    pub type Result<T> = std::result::Result<T, Anomaly>;
}
pub mod footprint { pub type Footprint = crate::Payload<1>; }
pub mod epochs { pub type TextEpochs = crate::Payload<2>; }
type MembershipRange = Payload<3>;

// The clock is copied as a whole, including the optional recheck deadline.
#[derive(Clone, Copy)]
pub struct TotalFrame {
    pub live_at: timestamp::Timestamp,
    pub moving_valid_time: bool,
}

#[derive(Clone, Copy)]
pub struct TotalTime {
    pub frame: TotalFrame,
    pub recheck_at: Option<timestamp::Timestamp>,
}

mod refusal {
    use vstd::prelude::*;

    verus! {
    pub fn refused() -> crate::error::Anomaly { crate::Payload(Vec::new()) }
    }
}
use refusal::refused;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/id/table.rs"]
mod table;
pub mod id { pub use crate::table::TableRef; }
#[path = "../../../rust/crates/index-section/src/section/key.rs"]
mod key;
pub mod section { pub use crate::key::SectionKey; }
#[path = "../../../rust/crates/index-witness/src/witness/parts.rs"]
mod parts;

mod laws;

fn main() {}

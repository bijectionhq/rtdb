#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_domain;
extern crate self as logkeeper_contract;
extern crate self as rtdb_history;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/framing.rs"]
pub mod framing;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/codec.rs"]
pub mod codec;
#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/storage-encoding/src/submessage.rs"]
pub mod submessage;
#[path = "../../../rust/crates/storage-encoding/src/proto_field.rs"]
pub mod proto_field;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::{DatabaseId, Version}, line::{Lsn, WriterEpoch}};
}
pub use line::Lsn;

// The image proof observes which code was passed to Anomaly::from_code.
// Cargo Verus checks these same constructors against the full anomaly contract.
pub mod errors {
    use vstd::prelude::*;
    verus! {
        pub enum Code { Extension, Header, Shard, Misaligned, Unmapped, InvalidBirth }
    }
    pub use Code::{
        Extension as FRAME_EXTENSION_UNSUPPORTED, Header as FRAME_HEADER, Shard as SHARD_FRAME_UNSUPPORTED,
        Misaligned as STREAM_MISALIGNED, Unmapped as VERSION_UNMAPPED,
    };
}

#[path = "../../../rust/crates/frame-evidence/src/frame_header/refusal.rs"]
mod refusal;
use refusal::{malformed, misaligned, unaligned_cut, unheld_version, unmapped_version, unsupported_stream};
pub use refusal::extension_unsupported;

/// What the header carries and no checked function looks into, and the refusals, whose words nobody reads here. The codec of
/// an idle Beacon's rounds promises nothing, so nothing is proved of them.
mod carried {
    use std::collections::BTreeMap;

    use crate::{errors::Code, malformed, proto_field::FieldError};
    use vstd::prelude::*;

    verus! {
    pub struct Anomaly(pub Code);

    impl Anomaly {
        pub open spec fn raised_by(self, code: Code) -> bool { self.0 == code }

        pub fn from_code<T>(code: Code, _message: T) -> (out: Self)
            ensures out.raised_by(code),
        {
            Self(code)
        }
    }

    pub struct IdleRound(pub Vec<u8>);
    pub struct SegmentHeader(pub Vec<u8>);

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct SegmentId(pub u128);

    pub struct ClusterId(pub String);

    impl ClusterId { pub fn as_str(&self) -> &str { self.0.as_str() } }

    #[derive(Clone, Copy, PartialEq, Eq, Structural)]
    pub struct ClockBounds { pub max_behind_us: u64, pub max_ahead_us: u64, pub max_rate_ppm: u32 }

    impl ClockBounds {
        pub const EXACT: ClockBounds = ClockBounds { max_behind_us: 0, max_ahead_us: 0, max_rate_ppm: 0 };

        /// The rule of Logkeeper's own contract.
        pub open spec fn valid(self) -> bool {
            self.max_behind_us <= self.max_ahead_us && self.max_ahead_us <= MAX_CLOCK_BOUND_US
                && self.max_rate_ppm <= MAX_CLOCK_RATE_PPM
        }

        pub fn is_valid(self) -> (out: bool)
            ensures out == self.valid(),
        {
            self.max_behind_us <= self.max_ahead_us && self.max_ahead_us <= MAX_CLOCK_BOUND_US
                && self.max_rate_ppm <= MAX_CLOCK_RATE_PPM
        }
    }

    pub fn encode(
        _out: &mut Vec<u8>, _segment: SegmentId, _floor: ClockBounds, _tail: Option<&BTreeMap<SegmentId, SegmentHeader>>,
        _rounds: &[IdleRound],
    ) -> Result<(), Anomaly> {
        Err(malformed())
    }

    pub fn decode(
        _bytes: &[u8], _segment: SegmentId,
    ) -> Result<(ClockBounds, Vec<IdleRound>, BTreeMap<SegmentId, SegmentHeader>), Anomaly> {
        Err(malformed())
    }

    pub fn own_history() -> (out: Anomaly)
        ensures out.raised_by(Code::InvalidBirth),
    {
        Anomaly(Code::InvalidBirth)
    }

    pub fn unfit_import() -> (out: Anomaly)
        ensures out.raised_by(Code::InvalidBirth),
    {
        Anomaly(Code::InvalidBirth)
    }

    pub fn unset_statement() -> (out: Anomaly)
        ensures out.raised_by(Code::InvalidBirth),
    {
        Anomaly(Code::InvalidBirth)
    }

    pub fn unread_birth(_error: FieldError) -> (out: Anomaly)
        ensures out.raised_by(Code::InvalidBirth),
    {
        Anomaly(Code::InvalidBirth)
    }

    pub const MAX_CLOCK_BOUND_US: u64 = 600_000_000;
    pub const MAX_CLOCK_RATE_PPM: u32 = 5_000;

    /// The limit of an extension's length. No contract names it.
    pub const CONTINUING_FRAME_HEADER_MAX_BYTES: usize = 125;
    }
}
pub use carried::{ClusterId, SegmentHeader, SegmentId};
pub mod lapse { pub use crate::carried::ClockBounds; }
use carried::{
    CONTINUING_FRAME_HEADER_MAX_BYTES, own_history, unfit_import, unread_birth, unset_statement,
};
pub mod error {
    pub use crate::carried::Anomaly;
    pub type Result<T> = std::result::Result<T, Anomaly>;
}
mod idle { pub use crate::carried::{IdleRound, decode, encode}; }

#[path = "../../../rust/crates/frame-evidence/src/frame_header/version_line.rs"]
mod version_line;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/coordinates.rs"]
mod coordinates;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/commitment.rs"]
mod commitment;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/header.rs"]
mod header;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/decision_kind.rs"]
mod decision_kind;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/local.rs"]
mod local;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/layout.rs"]
mod layout;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/wire.rs"]
mod wire;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/opening.rs"]
mod opening;

#[path = "../../../rust/crates/domain/src/birth_terms/statement.rs"]
mod statement;
#[path = "../../../rust/crates/history/src/identity/imported.rs"]
mod imported;
#[path = "../../../rust/crates/history/src/identity/birth.rs"]
mod birth;
#[path = "../../../rust/crates/history/src/identity/birth_image.rs"]
pub mod birth_image;
mod lineage { pub use crate::{birth::Birth, birth_image}; }

mod laws;

fn main() {}

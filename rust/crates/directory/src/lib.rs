//! The cell's registers on the object store (IDEAL draft 4 §7 to §9, SPEC r4 §5): `route/`, `name/`, `member/` and
//! `due/`, each key a conditional-put register ([`registers`]) over a [`ConditionalStore`] ([`store`]).
//!
//! Who writes a database is decided by its head register alone, through Logkeeper's seal; nothing here does. Routes,
//! members and timers are inert hints (T9), and a name record has three states, none an intent.
//!
//! Backends: [`FileStore`] for development and simulation, and `S3Store` (feature `s3`) in production, on S3's
//! conditional writes.

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use rtdb_types::{Anomaly, AnomalyCategory};
use serde::{Deserialize, Serialize};

mod directory_io;
pub use directory_io::open_for_sync;

pub mod registers;
pub mod store;
#[cfg(feature = "s3")]
pub mod s3;

pub use registers::{
    Db, DueKind, DueMarker, LossRecord, LossStage, MaskingMark, NamedRecord, Registers, RetryId, RetryRecord, RetryTimer, SegmentSubject, SubjectMember, SurvivingCut, Tagged,
};
pub use store::{ConditionalStore, Expect, FileStore, Put, Tag};
#[cfg(feature = "s3")]
pub use s3::S3Store;

/// A record or page format version (OD-SP22).
pub type FormatVersion = u32;
/// Milliseconds since the Unix epoch, by the writer's or the reader's clock.
pub type Millis = i64;

/// The code of an anomaly after which a write may or may not have applied: re-read before acting.
pub const OUTCOME_UNKNOWN: &str = "rtdb.directory/outcome-unknown";

pub fn now_ms() -> Millis {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|elapsed| elapsed.as_millis() as Millis).unwrap_or(0)
}

macro_rules! component {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self { Self(value.into()) }
            pub fn as_str(&self) -> &str { &self.0 }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) }
        }
    };
}

component!(
    /// A pool: the unit of compute isolation. Leads every pool-written register key.
    Pool
);
component!(
    /// A cell. Leads every route key.
    Cell
);
component!(
    /// A storage domain: the unit of object and key isolation.
    Domain
);
component!(
    /// A node id, as named by the node's certificate. Members are keyed by it, never by a key digest.
    NodeId
);

pub(crate) fn outcome_unknown(message: impl Into<String>) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, OUTCOME_UNKNOWN, message.into())
}

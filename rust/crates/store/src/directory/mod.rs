//! Register encodings shared by the cell, writer and fold.

use std::fmt;

use rtdb_value::error::{Anomaly, AnomalyCategory};
use serde::{Deserialize, Serialize};

pub mod registers;
pub mod log_ended;
pub mod obligations;
pub mod objects;
#[cfg(test)]
mod test_store;

pub use registers::{Db, Registers, Tagged};
pub use objects::RegisterObjects;

/// A record or page format version (OD-SP22).
pub type FormatVersion = u32;
/// Milliseconds since the Unix epoch, by the writer's or the reader's clock.
pub type Millis = i64;
/// Microseconds since the Unix epoch on the Store clock.
pub type Micros = i64;

/// The code of an anomaly after which a write may or may not have applied: re-read before acting.
pub const OUTCOME_UNKNOWN: &str = "rtdb.directory/outcome-unknown";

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

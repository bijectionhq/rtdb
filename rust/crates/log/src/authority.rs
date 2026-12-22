//! The writer epoch a caller may publish under.

use logkeeper_contract::{Head, Versioned};
use rtdb_value::coord::WriterEpoch;

use crate::scoped_head::HeadObservation;

/// The writer epoch a seal of the database's head installs. The keepers fence it, and nothing here can renew it.
///
/// No other crate builds one from a number: it is read from an observed head, or derived from the head a seal
/// replaces. A fenced writer still holds the lower epoch it once installed, so every shared register compares it again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct AppendAuthority {
    pub epoch: WriterEpoch,
}

impl AppendAuthority {
    /// The epoch the seal that replaces `base` installs. A cold restore publishes its root under it before that seal
    /// lands. `None` when the head version cannot grow.
    pub fn succeeding(base: &Versioned<Head>) -> Option<Self> {
        Some(Self { epoch: WriterEpoch(base.version.0.checked_add(1)?) })
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn fixture(epoch: u64) -> Self { Self { epoch: WriterEpoch(epoch) } }
}

impl HeadObservation {
    /// The epoch of the tenure this head was observed under.
    pub fn authority(&self) -> AppendAuthority {
        AppendAuthority { epoch: WriterEpoch(self.writer_epoch) }
    }
}

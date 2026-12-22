//! Signed fields consumed by the restore register, replay and reverse pages.

use logkeeper_contract::Lsn;
use rtdb_value::{coord::Version, timestamp::Timestamp};

/// The control fields of a `Record::Restored` frame opened through `FrameHeader.restore_digest`.
/// `restore_time_micros` is the R127 commit instant assigned to the marker by the writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoredControlFields {
    pub marker_position: Lsn,
    pub marker_version: Version,
    pub cap_position: Version,
    pub cap_time_micros: Option<i64>,
    pub previous_marker: Option<Version>,
    pub restore_time_micros: Option<i64>,
}

impl RestoredControlFields {
    pub fn link(&self) -> crate::basis::RestoreLink {
        crate::basis::RestoreLink {
            cap: self.cap_position,
            cap_time: self.cap_time_micros.map(Timestamp),
            marker: self.marker_version,
            marker_commit: self.restore_time_micros.map(Timestamp),
        }
    }

    pub fn valid(&self) -> bool {
        self.marker_position > Lsn(0)
            && self.link().checked_time(self.previous_marker.map(|p| p.0)).is_some()
    }

    /// Check this opened record against every newer record read so far.
    pub fn backlink(&self, newer: Option<crate::basis::RestoreBoundary>) -> crate::basis::RestoreStep {
        crate::basis::RestoreBoundary::step(
            newer, self.link(), self.previous_marker.map(|p| p.0), self.marker_position.0,
        )
    }
}

//! What holds a database's history back from compaction, and what releases it: scoped holds, named pins, the history
//! window and the raised history floor.

use std::time::Duration;

use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};

use rtdb_history::history_pin::{HistoryPinState, MAX_HISTORY_WINDOW};

use crate::meta::{DEFAULT_HISTORY_WINDOW, Map};

use super::{DbHead, HeldScope};

#[derive(Clone, Debug, Default)]
pub(crate) struct Retention {
    pub(crate) scoped: Map<([u8; 32], [u8; 16]), HeldScope>,
    /// The named holds on this database's own history, each at the system time it holds from, until it expires.
    pub(crate) pins: Map<String, HistoryPinState>,
    /// How far back in system time compaction keeps superseded versions in the current files.
    pub(crate) window_micros: u64,
    /// The history floor the last `HistoryFloorRaised` raised this database's history to, if any.
    pub(crate) raised: Option<RaisedFloor>,
}

/// A history floor raised by a `HistoryFloorRaised` record: the batch at `position`, whose system time is `time`.
/// Exact cuts below `position` are refused even at `time`; history below `position` is collectable (spec/history.allium `RaiseFloor`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaisedFloor {
    pub position: u64,
    pub time: Timestamp,
}

impl DbHead {
    /// An exact cut at the raised version or above it can pass the version floor.
    pub fn check_retained_version(&self, version: Version) -> Result<()> {
        if let Some(floor) = self.raised_floor().filter(|floor| version.0 < floor.position) {
            return Err(Anomaly::from_code(crate::errors::CUT_RETIRED, "The read cut is below the raised history floor")
                .with_context("position", version.0.into()).with_context("floor", floor.position.into()));
        }
        if let Some((marker, _)) = self.shard_placement().xact_cutover()
            && version < marker
        {
            return Err(Anomaly::from_code(crate::errors::CUT_RETIRED, "The read cut is below the checked Xact cutover")
                .with_context("position", version.0.into()).with_context("floor", marker.0.into()));
        }
        Ok(())
    }
}

impl Retention {
    pub fn history_window(&self) -> Duration { Duration::from_micros(self.window_micros) }

    /// The window the history floor trails each published root by: the folded one, or [`DEFAULT_HISTORY_WINDOW`] while
    /// none is set.
    pub fn readable_window(&self) -> Duration {
        match self.window_micros { 0 => DEFAULT_HISTORY_WINDOW, _ => self.history_window() }
    }

    pub fn check_store_purge_retention(&self) -> Result<()> {
        // Scoped holds use projected bases with a different version line.
        if !self.scoped.is_empty() {
            return Err(Anomaly::from_code(crate::errors::PURGE_RETENTION,
                "A scoped hold still retains history"));
        }
        Ok(())
    }

    /// Folds a raise of the history floor to `raised`, which must lie above the floor raised last at both its position
    /// and its time: a raise is monotone, and the writer appends none that would not raise.
    pub(crate) fn raise_floor(&mut self, raised: RaisedFloor) -> Result<()> {
        if self.raised.is_some_and(|current| raised.position <= current.position || raised.time < current.time) {
            return Err(Anomaly::from_code(crate::errors::HISTORY_FLOOR_LOWERED,
                "A history floor raise does not lie above the floor raised last"));
        }
        self.raised = Some(raised);
        Ok(())
    }

    pub(crate) fn set_window(&mut self, micros: u64) -> Result<()> {
        if Duration::from_micros(micros) > MAX_HISTORY_WINDOW {
            return Err(Anomaly::from_code(crate::errors::HISTORY_WINDOW, "A database's history window is at most 35 days"));
        }
        self.window_micros = micros;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_checked_placement_retires_cuts_before_the_marker_during_floor_publication() {
        use rtdb_format::log_record::shard::{ShardId, ShardRecord};

        let head = DbHead::genesis([1; 16]);
        let prepared = head.fold_shard_record(&ShardRecord::Prepare {
            shard: ShardId(1), database: uuid::Uuid::from_u128(2), capacity: 16,
        }, 1).unwrap();
        assert!(prepared.check_retained_version(Version(2)).is_ok());

        let checked = prepared.fold_shard_record(&ShardRecord::CutoverChecked { time: Timestamp(30) }, 3).unwrap();
        assert_eq!(checked.check_retained_version(Version(2)).unwrap_err().code, crate::errors::CUT_RETIRED);
        assert!(checked.check_retained_version(Version(3)).is_ok());

        let raise = crate::history::control_section(&crate::sections::HistoryFloorRaised { position: Version(4), time: 30 });
        let checked = checked.fold_control(&raise, 5).unwrap();
        assert_eq!(checked.check_retained_version(Version(3)).unwrap_err().code, crate::errors::CUT_RETIRED);
        assert!(checked.check_retained_version(Version(4)).is_ok());
    }

    #[test]
    fn a_raise_folds_only_above_the_floor_raised_last() {
        let mut retention = Retention::default();
        retention.raise_floor(RaisedFloor { position: 5, time: Timestamp(50) }).unwrap();
        assert_eq!(retention.raise_floor(RaisedFloor { position: 5, time: Timestamp(60) }).unwrap_err().code.name,
            crate::errors::HISTORY_FLOOR_LOWERED.name);
        assert_eq!(retention.raise_floor(RaisedFloor { position: 4, time: Timestamp(60) }).unwrap_err().code.name,
            crate::errors::HISTORY_FLOOR_LOWERED.name);
        assert_eq!(retention.raise_floor(RaisedFloor { position: 6, time: Timestamp(49) }).unwrap_err().code.name,
            crate::errors::HISTORY_FLOOR_LOWERED.name);
        assert_eq!(retention.raised, Some(RaisedFloor { position: 5, time: Timestamp(50) }), "a refused raise leaves the floor");
        retention.raise_floor(RaisedFloor { position: 9, time: Timestamp(50) }).unwrap();
        assert_eq!(retention.raised, Some(RaisedFloor { position: 9, time: Timestamp(50) }));
    }
}

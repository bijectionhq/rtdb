//! What holds a database's history back from compaction: scoped holds, named pins, the pins its forks hold on it and
//! the history window.

use std::time::Duration;

use rtdb_types::{Anomaly, Result};

use super::{HeldPin, MAX_HISTORY_WINDOW, Map, PinnedRoot, scoped_hold::HeldScope};

#[derive(Clone, Debug, Default)]
pub(super) struct Retention {
    pub(super) scoped: Map<([u8; 32], [u8; 16]), HeldScope>,
    /// The named holds on this database's own history, each at the system time it holds from, until it expires.
    pub(super) pins: Map<String, HeldPin>,
    pub(super) fork_pins: Map<[u8; 16], PinnedRoot>,
    /// How far back in system time compaction keeps superseded versions in the current files.
    pub(super) window_micros: u64,
}

impl Retention {
    pub(super) fn set_window(&mut self, micros: u64) -> Result<()> {
        if Duration::from_micros(micros) > MAX_HISTORY_WINDOW {
            return Err(Anomaly::incorrect("rtdb.multi/history-window", "A database's history window is at most 35 days"));
        }
        self.window_micros = micros;
        Ok(())
    }
}

//! What holds a database's history back from compaction: scoped holds, named pins and
//! the history window.

use std::time::Duration;

use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::meta::{DEFAULT_HISTORY_WINDOW, MAX_HISTORY_WINDOW, Map};

use super::{HeldPin, HeldScope};

#[derive(Clone, Debug, Default)]
pub(crate) struct Retention {
    pub(crate) scoped: Map<([u8; 32], [u8; 16]), HeldScope>,
    /// The named holds on this database's own history, each at the system time it holds from, until it expires.
    pub(crate) pins: Map<String, HeldPin>,
    /// How far back in system time compaction keeps superseded versions in the current files.
    pub(crate) window_micros: u64,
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
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/purge-retention",
                "A scoped hold still retains history"));
        }
        Ok(())
    }

    pub(crate) fn set_window(&mut self, micros: u64) -> Result<()> {
        if Duration::from_micros(micros) > MAX_HISTORY_WINDOW {
            return Err(Anomaly::incorrect("rtdb.multi/history-window", "A database's history window is at most 35 days"));
        }
        self.window_micros = micros;
        Ok(())
    }
}

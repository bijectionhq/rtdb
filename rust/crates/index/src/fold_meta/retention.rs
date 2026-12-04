//! What holds a database's history back from compaction: scoped holds, named pins, the pins its forks hold on it and
//! the history window.

use super::{HeldPin, Map, PinnedRoot, scoped_hold::HeldScope};

#[derive(Clone, Debug, Default)]
pub(super) struct Retention {
    pub(super) scoped: Map<([u8; 32], [u8; 16]), HeldScope>,
    /// The named holds on this database's own history, each at the system time it holds from, until it expires.
    pub(super) pins: Map<String, HeldPin>,
    pub(super) fork_pins: Map<[u8; 16], PinnedRoot>,
    /// How far back in system time compaction keeps superseded versions in the current files.
    pub(super) window_micros: u64,
}

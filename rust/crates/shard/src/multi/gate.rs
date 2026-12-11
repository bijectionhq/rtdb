//! The global-record gate (SHARD-v2 §5, V6′): which grants an uncommitted global record of home's holds back, and when
//! a new gate window may open.
//!
//! - A global record of the visible class (a definition, a custody revocation, a `Restored`, an erase or any masking
//!   record) gates the grants of every shard other than home until it commits. Home's own pipeline speculates past it.
//! - A `Place` or a `Stream` gates only the two shards it concerns, the giving and the receiving one. A shard's failover
//!   is a `Place` that moves nothing and gates nobody.
//! - A record that only retention changes is shipped to every shard and gates nobody (A21).
//!
//! Visible-class globals open gate windows. A global granted while a window is open joins it, and the globals one grant
//! batch holds sit at consecutive versions. A new window opens only once `gate_window_gap` rounds of the sequencer
//! passed since the last one closed, so the shards other than home run between two windows; with no shard other than
//! home holding a grant there is nobody to starve, and it opens at once.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::coord::Version;

/// The default distance between two gate windows, in sequencer rounds (SHARD-v2 §5: ten keeper rounds).
pub const GATE_WINDOW_GAP: u64 = 10;

/// Whom an uncommitted global record holds back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Reach {
    /// Every shard other than home: the visible class.
    Visible,
    /// Only these shards: a `Place` or a `Stream`'s giving and receiving shard.
    Shards(BTreeSet<ShardId>),
}

/// Home's versions that hold a global record that gates, or may, and have not committed (V6′).
#[derive(Clone, Debug)]
pub(crate) struct Armed {
    versions: BTreeMap<Version, Reach>,
    /// The sequencer's rounds so far: every grant batch is one.
    rounds: u64,
    /// The round the last gate window closed at.
    closed_at: Option<u64>,
    gap: u64,
}

impl Default for Armed {
    fn default() -> Self { Self::with_gap(GATE_WINDOW_GAP) }
}

impl Armed {
    pub(crate) fn with_gap(gap: u64) -> Self {
        Self { versions: BTreeMap::new(), rounds: 0, closed_at: None, gap }
    }

    /// Arms `version` for `reach`.
    pub(crate) fn insert(&mut self, version: Version, reach: Reach) { self.versions.insert(version, reach); }

    /// Disarms `version`; the last visible-class one closes the gate window.
    pub(crate) fn remove(&mut self, version: &Version) {
        let was_open = self.window_open();
        self.versions.remove(version);
        if was_open && !self.window_open() {
            self.closed_at = Some(self.rounds);
        }
    }

    pub(crate) fn contains(&self, version: &Version) -> bool { self.versions.contains_key(version) }

    /// The armed versions of the visible class: the globals that hold back every shard other than home, which a failover
    /// condition-4 check reads (SHARD-v2 §7).
    pub(crate) fn visible_versions(&self) -> BTreeSet<Version> {
        self.versions.iter().filter(|(_, reach)| **reach == Reach::Visible).map(|(version, _)| *version).collect()
    }

    pub(crate) fn len(&self) -> usize { self.versions.len() }

    /// Whether a `Place` or a `Stream` is armed and uncommitted: a scoped erase is granted only once none is (SHARD-v2 §5.1 K5).
    pub(crate) fn places_pending(&self) -> bool { self.versions.values().any(|reach| matches!(reach, Reach::Shards(_))) }

    /// The oldest armed version that holds back grants to `shard`: none for home, which speculates past every global.
    pub(crate) fn oldest_for(&self, shard: ShardId) -> Option<Version> {
        if shard == ShardId::HOME {
            return None;
        }
        self.versions.iter().find(|(_, reach)| match reach {
            Reach::Visible => true,
            Reach::Shards(shards) => shards.contains(&shard),
        }).map(|(version, _)| *version)
    }

    /// Whether a grant to `shard` waits.
    pub(crate) fn gates(&self, shard: ShardId) -> bool { self.oldest_for(shard).is_some() }

    /// Whether a gate window is open: a visible-class global is uncommitted.
    pub(crate) fn window_open(&self) -> bool { self.versions.values().any(|reach| *reach == Reach::Visible) }

    /// One round of the sequencer passed.
    pub(crate) fn tick(&mut self) { self.rounds = self.rounds.saturating_add(1); }

    /// Whether the gap after the last window's closing is over, or no window closed yet.
    pub(crate) fn gap_elapsed(&self) -> bool {
        self.closed_at.map_or(true, |closed| self.rounds.saturating_sub(closed) >= self.gap)
    }

    /// Whether a visible-class global may be granted now: it joins the window that is open, or opens one once the gap
    /// is over or no shard other than home holds a grant (`busy` false) that a gate would hold back.
    pub(crate) fn may_open(&self, busy: bool) -> bool { self.window_open() || !busy || self.gap_elapsed() }

    /// Whether the gap after the last window is still running, which each round of the sequencer shortens.
    pub(crate) fn in_gap(&self) -> bool { !self.window_open() && !self.gap_elapsed() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shards(ids: &[u32]) -> Reach { Reach::Shards(ids.iter().map(|id| ShardId(*id)).collect()) }

    #[test]
    fn a_place_gates_only_its_two_shards_and_never_home() {
        let mut armed = Armed::default();
        armed.insert(Version(5), shards(&[1, 2]));
        assert!(armed.gates(ShardId(1)) && armed.gates(ShardId(2)));
        assert!(!armed.gates(ShardId(3)), "a Place between shards 1 and 2 holds shard 3 back by nothing");
        assert!(!armed.gates(ShardId::HOME));
        assert_eq!(armed.oldest_for(ShardId(2)), Some(Version(5)));
    }

    #[test]
    fn a_visible_global_gates_every_shard_but_home() {
        let mut armed = Armed::default();
        armed.insert(Version(7), Reach::Visible);
        assert!([1, 2, 3].iter().all(|shard| armed.gates(ShardId(*shard))));
        assert!(!armed.gates(ShardId::HOME));
        armed.remove(&Version(7));
        assert!(!armed.gates(ShardId(1)));
    }

    #[test]
    fn the_oldest_gating_version_is_the_oldest_that_concerns_the_shard() {
        let mut armed = Armed::default();
        armed.insert(Version(4), shards(&[1, 2]));
        armed.insert(Version(6), Reach::Visible);
        assert_eq!(armed.oldest_for(ShardId(3)), Some(Version(6)));
        assert_eq!(armed.oldest_for(ShardId(1)), Some(Version(4)));
    }

    #[test]
    fn a_new_window_waits_for_the_gap_while_a_shard_holds_a_grant() {
        let mut armed = Armed::with_gap(3);
        assert!(armed.may_open(true), "the first window opens at once");
        armed.insert(Version(1), Reach::Visible);
        assert!(armed.may_open(true), "a global joins the window that is open");
        armed.remove(&Version(1));
        assert!(!armed.may_open(true), "the window just closed");
        assert!(armed.in_gap());
        armed.tick();
        armed.tick();
        assert!(!armed.may_open(true));
        armed.tick();
        assert!(armed.may_open(true), "the gap is over");
        assert!(!armed.in_gap());
    }

    #[test]
    fn a_window_opens_at_once_when_no_other_shard_holds_a_grant() {
        let mut armed = Armed::with_gap(10);
        armed.insert(Version(1), Reach::Visible);
        armed.remove(&Version(1));
        assert!(armed.may_open(false));
    }

    #[test]
    fn the_visible_versions_leave_out_a_place() {
        let mut armed = Armed::default();
        armed.insert(Version(3), shards(&[1]));
        armed.insert(Version(5), Reach::Visible);
        assert_eq!(armed.visible_versions(), BTreeSet::from([Version(5)]));
        armed.remove(&Version(5));
        assert!(armed.visible_versions().is_empty());
    }

    #[test]
    fn a_place_never_opens_or_closes_a_window() {
        let mut armed = Armed::with_gap(10);
        armed.insert(Version(1), shards(&[1]));
        armed.remove(&Version(1));
        assert!(armed.may_open(true), "only a visible-class global closes a window");
    }
}

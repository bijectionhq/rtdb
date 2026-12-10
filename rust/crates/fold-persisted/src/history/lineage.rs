//! Where a database stands in its fork family: the lineage that seals its keyrings, the fork that made it, its
//! ancestors and their caps, the loss it succeeds and the restores done in place.

use rtdb_history::lineage::RestoreMark;
use {rtdb_value::{timestamp::Timestamp, coord::Version}, rtdb_budget::kernel::ForkEdge as KernelEdge, rtdb_keys::names::LineageId};

use rtdb_history::lineage::fork_pins::ForkPins;

use rtdb_fold_core::ancestry::Ancestor;

use crate::meta::{ForkCap, ForkEdge, Map};

use super::Restore;

#[derive(Clone, Debug)]
pub(crate) struct Lineage {
    /// The fork family whose lineage key seals this database's keyrings: its own id at genesis, its parent's in a fork.
    pub(crate) id: LineageId,
    pub(crate) edge: Option<ForkEdge>,
    /// The number of fork edges since the last materialized ancestor.
    pub(crate) depth: u32,
    /// The database this one succeeds as its declared loss: it serves only once that database's checked `End` names it
    /// as its lost successor. A successor of a fork child that never flushed inherits the child's fork parent's root, so
    /// the lost database is not its first ancestor.
    pub(crate) succeeds_loss: Option<[u8; 16]>,
    /// This database id's fork ancestors, parent first.
    pub(crate) ancestors: Vec<Ancestor>,
    /// The caps of the forks this database id descends from at a cut below their basis root, until every file they
    /// cap has been rewritten.
    pub(crate) caps: Vec<ForkCap>,
    pub(crate) fork_pins: ForkPins,
    /// The newest in-place restores of this database id, oldest first, at most [`super::MAX_RESTORES`].
    pub(crate) restores: Vec<Restore>,
    /// The newest restore dropped from `restores` past [`super::MAX_RESTORES`], so that a cursor below the feed's floor
    /// learns of the last restore its gap held.
    pub(crate) evicted_restore: Option<RestoreMark>,
    /// The name each kept restore's fork is bound to, by the fork.
    pub(crate) kept_names: Map<[u8; 16], String>,
}

impl Lineage {
    pub(crate) fn genesis(database_id: [u8; 16]) -> Self {
        Self {
            id: LineageId(database_id), edge: None, depth: 0, succeeds_loss: None, ancestors: Vec::new(), caps: Vec::new(),
            fork_pins: ForkPins::default(), restores: Vec::new(), evicted_restore: None, kept_names: Map::new(),
        }
    }

    pub(crate) fn clear_caps(&mut self, at: u64) { self.caps.retain(|cap| cap.at > at); }

    pub(crate) fn materialize(&mut self, at: u64) {
        self.clear_caps(at);
        if self.caps.is_empty() && self.birth_edge().is_some_and(|edge| edge.predecessor.through.0 <= at) {
            self.depth = 0;
        }
    }

    pub fn id(&self) -> LineageId { self.id }

    pub fn edge(&self) -> Option<KernelEdge> {
        self.birth_edge().filter(|_| self.depth != 0)
    }

    pub fn birth_edge(&self) -> Option<KernelEdge> { self.edge.map(Into::into) }

    /// How many forks deep this database is; a fork of it is one deeper.
    pub fn fork_depth(&self) -> u32 { self.depth }

    /// The database this one succeeds as a declared loss, if it is a loss successor.
    pub fn succeeds_loss(&self) -> Option<[u8; 16]> { self.succeeds_loss }

    pub fn ancestors(&self) -> &[Ancestor] { &self.ancestors }

    pub fn fork_caps(&self) -> &[ForkCap] { &self.caps }

    /// The system time above which the events of a file a cap judges at `capped_at`
    /// are invisible here: the lowest cap of a fork whose basis root holds the file. `None` for a file of this database
    /// id's own written since.
    pub fn inherited_cap(&self, capped_at: Version) -> Option<Timestamp> {
        self.caps.iter().filter(|cap| capped_at.0 <= cap.at).map(|cap| cap.system_time).min()
    }
}

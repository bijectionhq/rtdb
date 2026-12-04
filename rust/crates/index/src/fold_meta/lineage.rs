//! Where a database stands in its fork family: the lineage that seals its keyrings, the fork that made it, its
//! ancestors and their caps, the loss it succeeds and the restores done in place.

use rtdb_types::{Timestamp, kernel::{ForkEdge as KernelEdge, LineageId, Pos}};

use super::{Ancestor, ForkCap, ForkEdge, Map, Restore, RestoreMark};

#[derive(Clone, Debug)]
pub struct Lineage {
    /// The fork family whose lineage key seals this database's keyrings: its own id at genesis, its parent's in a fork.
    pub(super) id: LineageId,
    pub(super) edge: Option<ForkEdge>,
    /// How many forks deep this database is: zero for one created empty, its parent's plus one for a fork child.
    pub(super) depth: u32,
    /// The database this one succeeds as its declared loss: it serves only once that database's checked `End` names it
    /// as its lost successor. A successor of a fork child that never flushed inherits the child's fork parent's root, so
    /// the lost database is not its first ancestor.
    pub(super) succeeds_loss: Option<[u8; 16]>,
    /// This database id's fork ancestors, parent first.
    pub(super) ancestors: Vec<Ancestor>,
    /// The caps of the forks this database id descends from at a cut below their basis root, until every file they
    /// cap has been rewritten.
    pub(super) caps: Vec<ForkCap>,
    /// The newest in-place restores of this database id, oldest first, at most [`super::MAX_RESTORES`].
    pub(super) restores: Vec<Restore>,
    /// The newest restore dropped from `restores` past [`super::MAX_RESTORES`], so that a cursor below the feed's floor
    /// learns of the last restore its gap held.
    pub(super) evicted_restore: Option<RestoreMark>,
    /// The name each kept restore's fork is bound to, by the fork.
    pub(super) kept_names: Map<[u8; 16], String>,
}

impl Lineage {
    pub(super) fn genesis(database_id: [u8; 16]) -> Self {
        Self {
            id: LineageId(database_id), edge: None, depth: 0, succeeds_loss: None, ancestors: Vec::new(), caps: Vec::new(),
            restores: Vec::new(), evicted_restore: None, kept_names: Map::new(),
        }
    }

    /// No current file is a fork ancestor's under a cap at or below `at` any more: each such cap is dropped.
    pub(super) fn materialize(&mut self, at: u64) { self.caps.retain(|cap| cap.at > at); }

    pub fn id(&self) -> LineageId { self.id }
    pub fn edge(&self) -> Option<KernelEdge> { self.edge.map(Into::into) }

    /// How many forks deep this database is; a fork of it is one deeper.
    pub fn fork_depth(&self) -> u32 { self.depth }

    /// The database this one succeeds as a declared loss, if it is a loss successor.
    pub fn succeeds_loss(&self) -> Option<[u8; 16]> { self.succeeds_loss }

    pub fn ancestors(&self) -> &[Ancestor] { &self.ancestors }

    pub fn fork_caps(&self) -> &[ForkCap] { &self.caps }

    /// The system time above which the events of a file a cap judges at `capped_at` ([`crate::catalog::TableTries::capped_at`])
    /// are invisible here: the lowest cap of a fork whose basis root holds the file. `None` for a file of this database
    /// id's own written since.
    pub fn inherited_cap(&self, capped_at: Pos) -> Option<Timestamp> {
        self.caps.iter().filter(|cap| capped_at.0 <= cap.at).map(|cap| cap.system_time).min()
    }
}

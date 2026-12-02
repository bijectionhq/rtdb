use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

use crate::{Digest, Incarnation, Name, Position, SourcePosition, Src};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Edge {
    pub name: Name,
    pub digest: Digest,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Scope {
    Names(BTreeSet<Name>),
    Producer(Incarnation),
    Database,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EdgeSet {
    Known(Vec<Edge>),
    Unknown(Scope),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CutLife {
    first: Position,
    retired: Option<Position>,
}

impl CutLife {
    pub fn new(first: Position, retired: Option<Position>) -> Option<Self> {
        retired
            .is_none_or(|retired| first < retired)
            .then_some(Self { first, retired })
    }

    pub fn intersects(self, cuts: &RangeInclusive<Position>) -> bool {
        !cuts.is_empty()
            && crate::decision::interval_live(self.first, self.retired, *cuts.start(), *cuts.end())
    }
}

/// A snapshot of edges supplied by the applied history; one snapshot per ledger decision.
/// Ranges are inclusive. Supply the union of edges in the range, including frame keys.
/// Report unknown coverage with its conservative scope.
pub trait Edges: SourceWatermarks {
    fn catalog(&self, cuts: RangeInclusive<Position>) -> EdgeSet;
    fn replica(&self, positions: RangeInclusive<Position>) -> EdgeSet;
    fn source(&self, source: Src, positions: RangeInclusive<SourcePosition>) -> EdgeSet;
    /// Return the complete source inventory at this snapshot.
    fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>>;
}

/// The greatest source coordinate resolved by the certified replica prefix at `through`.
pub trait SourceWatermarks {
    fn intake_at(&self, source: Src, through: Position) -> Option<SourcePosition>;
}

/// The members and key generations decoded from an authenticated checkpoint image.
/// The recovery root separately carries the replica suffix starting at `through + 1`.
pub trait RecoveryEdges {
    fn cover_edges(&self) -> EdgeSet;
}

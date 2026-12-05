use std::{collections::{BTreeMap, BTreeSet}, ops::RangeInclusive};

use rtdb_types::source::SourceCursor;
use uuid::Uuid;

use crate::{DatabaseId, EdgeSet, Edges, Position, Scope, SourcePosition, SourceWatermarks, Src, State, reach};
use super::CatalogRoot;

/// Placed catalog anchors and the upstream cursor decoded at a named anchor.
pub struct PlacedProjection {
    database: Uuid,
    catalogs: BTreeSet<CatalogRoot>,
    cursor: Option<(CatalogRoot, SourceCursor)>,
}

impl PlacedProjection {
    pub fn new(database: Uuid, catalogs: BTreeSet<CatalogRoot>, cursor: Option<(CatalogRoot, SourceCursor)>) -> Self {
        Self { database, catalogs, cursor }
    }

    pub fn database(&self) -> DatabaseId {
        rtdb_types::adapter::log_database_id(*self.database.as_bytes())
    }

    pub fn catalogs(&self) -> &BTreeSet<CatalogRoot> {
        &self.catalogs
    }

    pub fn cursor(&self) -> Option<&(CatalogRoot, SourceCursor)> {
        self.cursor.as_ref()
    }

    pub fn collection(&self) -> Coverage {
        let mut state = State::new(self.database());
        state.head = self.catalogs.iter().map(|(_, at, _)| *at).max().unwrap_or(0);
        if reach(&state, self).known() { Coverage::Known } else { Coverage::Unknown }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Coverage {
    Known,
    Unknown,
}

impl SourceWatermarks for PlacedProjection {
    fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
        None
    }
}

impl Edges for PlacedProjection {
    fn catalog(&self, cuts: RangeInclusive<Position>) -> EdgeSet {
        if cuts.is_empty() { EdgeSet::Known(Vec::new()) } else { EdgeSet::Unknown(Scope::Database) }
    }

    fn replica(&self, positions: RangeInclusive<Position>) -> EdgeSet {
        if positions.is_empty() { EdgeSet::Known(Vec::new()) } else { EdgeSet::Unknown(Scope::Database) }
    }

    fn source(&self, _: &Src, positions: RangeInclusive<SourcePosition>) -> EdgeSet {
        if positions.is_empty() { EdgeSet::Known(Vec::new()) } else { EdgeSet::Unknown(Scope::Database) }
    }

    fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placed_anchors_and_cursors_preserve_identity_without_certifying_ranges() {
        let database = Uuid::from_u128(12);
        let birth = (Uuid::from_u128(3), 9, [8; 32]);
        let current = (database, 12, [7; 32]);
        let cursor = SourceCursor::Partitions(BTreeMap::from([(1, 23), (2, 1)]));
        let catalogs = BTreeSet::from([birth, current]);
        let projection = PlacedProjection::new(database, catalogs.clone(), Some((current, cursor.clone())));
        assert_eq!(projection.database(), rtdb_types::adapter::log_database_id(*database.as_bytes()));
        assert_eq!(projection.catalogs(), &catalogs);
        assert_eq!(projection.cursor(), Some(&(current, cursor)));
        assert_eq!(projection.catalog(12..=12), EdgeSet::Unknown(Scope::Database));
        assert_eq!(projection.replica(10..=12), EdgeSet::Unknown(Scope::Database));
        assert_eq!(projection.source(&Src::Source, SourcePosition::FIRST..=SourcePosition::FIRST), EdgeSet::Unknown(Scope::Database));
        assert_eq!(projection.intake_at(&Src::Source, 12), None);
        assert_eq!(projection.source_heads(), None);
        assert_eq!(projection.collection(), Coverage::Unknown);
    }
}

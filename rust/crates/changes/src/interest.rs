#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scan;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod ordered_key;
pub use scan::told_through;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod interest_step;

use std::collections::BTreeSet;

use rtdb_value::error::{Anomaly, Result};
use rtdb_domain::scope::ScopeFilter;
use sha2::Digest as _;

use rtdb_typed_model::filter::{places::{self, Stands}, Filter, PartitionSelection, Predicate, ValidSelect};
use rtdb_schema::model::{Row, TableDef, TableName};

use interest_step::{Adds, Delivers};

/// The same evidence is required on both sides of each matching edit.
/// An empty column set still delivers the row envelope and valid-time slices.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub enum ChangeProjection {
    Full,
    Ids,
    Columns(BTreeSet<String>),
}

impl ChangeProjection {
    fn delivers(&self) -> Delivers {
        match self {
            Self::Full => Delivers::All,
            Self::Ids => Delivers::Envelope,
            Self::Columns(_) => Delivers::Named,
        }
    }

    pub fn check(&self, def: &TableDef) -> Result<()> {
        if let Self::Columns(columns) = self
            && columns.iter().any(|name| def.column(name).is_none())
        {
            return Err(Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, "A change projection names an undeclared column"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Selection {
    pub table: TableName,
    /// Empty exact keys and prefixes select every partition.
    pub partition_in: BTreeSet<Vec<u8>>,
    pub partition_prefixes: BTreeSet<Vec<u8>>,
    pub filter: Option<Filter>,
    pub projection: ChangeProjection,
}

/// A selection whose destinations are resolved at registration under the interest's authority.
#[derive(Clone)]
pub struct IndexedSelection {
    pub predicate: Predicate,
    pub projection: ChangeProjection,
}

impl IndexedSelection {
    pub fn new(selection: Selection) -> Option<Self> {
        let Selection { table, partition_in: places, partition_prefixes: families, filter, projection } = selection;
        let predicate = Predicate { table, partition_in: places, partition_prefixes: families, filter, valid: ValidSelect::All };
        predicate.memberships().next()?;
        Some(Self { predicate, projection })
    }

    pub fn predicate(&self) -> &Predicate { &self.predicate }
}

impl Selection {
    pub fn check_projection(&self, def: &TableDef) -> Result<()> {
        if interest_step::narrows_series(def.instant_series(), self.filter.is_some(), self.projection.delivers()) {
            return Err(Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, "Series changes require an unfiltered full or ids selection"));
        }
        self.projection.check(def)?;
        rtdb_typed_model::filter::check_partitions(&self.partition_in, &self.partition_prefixes).map_err(|detail| Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, detail))?;
        if let Some(filter) = &self.filter {
            filter.check(def).map_err(|detail| Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, detail))?;
        }
        Ok(())
    }

    /// Union the fields needed for matching and delivery within one table and reader scope.
    /// System cells are retained separately by storage.
    pub fn include_fields(&self, fields: &mut Option<BTreeSet<String>>) {
        match interest_step::adds(fields.is_none(), self.projection.delivers()) {
            Adds::Nothing => {}
            Adds::Everything => *fields = None,
            Adds::Own => if let Some(names) = fields { self.own_fields(names); },
        }
    }

    /// Adds the columns that the selection names and the fields of its filter.
    fn own_fields(&self, names: &mut BTreeSet<String>) {
        if let ChangeProjection::Columns(columns) = &self.projection {
            names.extend(columns.iter().cloned());
        }
        if let Some(filter) = &self.filter {
            rtdb_typed_model::filter::collect_filter_fields(filter, names);
        }
    }

    pub fn predicate(&self) -> Predicate {
        Predicate { table: self.table.clone(), partition_in: self.partition_in.clone(), partition_prefixes: self.partition_prefixes.clone(), valid: ValidSelect::All, filter: self.filter.clone() }
    }

    /// The rows of a predicate. A change selection has no valid-time part, so it takes the changes of all valid time.
    pub fn of(rows: Predicate, projection: ChangeProjection) -> Self {
        Self { table: rows.table, partition_in: rows.partition_in, partition_prefixes: rows.partition_prefixes, filter: rows.filter, projection }
    }

    pub fn literal_union(&self) -> Option<Self> {
        Some(Self::of(self.predicate().literal_union()?, self.projection.clone()))
    }

    /// Whether the selection names no place and no family, and so follows every place of its table: admission grants
    /// it only to the database's writer epoch.
    pub fn every_place(&self) -> bool { places::takes(self.naming(), Stands { listed: false, prefix_match: false, member: false }) }

    /// The places that the selection names, for a reader that has to act on them.
    pub fn partition_selection(&self) -> PartitionSelection<'_> { PartitionSelection::of(&self.partition_in, &self.partition_prefixes, false) }

    fn naming(&self) -> places::Places { places::naming(!self.partition_in.is_empty(), !self.partition_prefixes.is_empty(), false) }

    pub fn admits_place(&self, place: &[u8]) -> bool {
        places::takes(self.naming(), Stands {
            listed: self.partition_in.contains(place),
            prefix_match: self.partition_prefixes.iter().any(|prefix| place.starts_with(prefix)),
            member: false,
        })
    }

    pub fn matches(&self, row: &Row) -> bool {
        let placed = self.admits_place(&row.key.prefix);
        interest_step::selects(placed, self.filter.as_ref().filter(|_| placed).map(|filter| filter.matches(row)))
    }
}

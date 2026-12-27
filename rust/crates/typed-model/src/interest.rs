#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scan;
pub use scan::told_through;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod interest_step;

use std::collections::BTreeSet;

use rtdb_value::error::{Anomaly, Result};
use rtdb_domain::scope::ScopeFilter;
use sha2::Digest as _;

use crate::{
    filter::{places::{self, Stands}, Filter, NamedPlaces, Predicate, ValidSelect}, model::{Row, TableDef, TableName},
};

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
            return Err(Anomaly::from_code(crate::errors::INVALID_PREDICATE, "A change projection names an undeclared column"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Selection {
    pub table: TableName,
    /// Empty places and families select every place.
    pub places: BTreeSet<Vec<u8>>,
    pub families: BTreeSet<Vec<u8>>,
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
        let Selection { table, places, families, filter, projection } = selection;
        let predicate = Predicate { table, places, families, filter, valid: ValidSelect::All };
        predicate.memberships().next()?;
        Some(Self { predicate, projection })
    }

    pub fn predicate(&self) -> &Predicate { &self.predicate }
}

impl Selection {
    pub fn check_projection(&self, def: &TableDef) -> Result<()> {
        if interest_step::narrows_series(def.instant_series(), self.filter.is_some(), self.projection.delivers()) {
            return Err(Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Series changes require an unfiltered full or ids selection"));
        }
        self.projection.check(def)?;
        crate::filter::check_places(&self.places, &self.families).map_err(|detail| Anomaly::from_code(crate::errors::INVALID_PREDICATE, detail))?;
        if let Some(filter) = &self.filter {
            filter.check(def).map_err(|detail| Anomaly::from_code(crate::errors::INVALID_PREDICATE, detail))?;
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
            crate::filter::collect_filter_fields(filter, names);
        }
    }

    pub fn predicate(&self) -> Predicate {
        Predicate { table: self.table.clone(), places: self.places.clone(), families: self.families.clone(), valid: ValidSelect::All, filter: self.filter.clone() }
    }

    /// The rows of a predicate. A change selection has no valid-time part, so it takes the changes of all valid time.
    pub fn of(rows: Predicate, projection: ChangeProjection) -> Self {
        Self { table: rows.table, places: rows.places, families: rows.families, filter: rows.filter, projection }
    }

    pub fn literal_union(&self) -> Option<Self> {
        Some(Self::of(self.predicate().literal_union()?, self.projection.clone()))
    }

    /// Whether the selection names no place and no family, and so follows every place of its table: admission grants
    /// it only to the database's writer epoch.
    pub fn every_place(&self) -> bool { places::takes(self.naming(), Stands { listed: false, in_family: false, member: false }) }

    /// The places that the selection names, for a reader that has to act on them.
    pub fn named_places(&self) -> NamedPlaces<'_> { NamedPlaces::of(&self.places, &self.families, false) }

    fn naming(&self) -> places::Places { places::naming(!self.places.is_empty(), !self.families.is_empty(), false) }

    pub fn admits_place(&self, place: &[u8]) -> bool {
        places::takes(self.naming(), Stands {
            listed: self.places.contains(place),
            in_family: !self.families.is_empty() && self.families.contains(rtdb_value::place::family_of(place)),
            member: false,
        })
    }

    pub fn matches(&self, row: &Row) -> bool {
        let placed = self.admits_place(&row.place);
        interest_step::selects(placed, self.filter.as_ref().filter(|_| placed).map(|filter| filter.matches(row)))
    }
}

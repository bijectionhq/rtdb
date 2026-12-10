//! Passive place selection and change interest dependencies.

use std::collections::BTreeSet;

use crate::{filter::Filter, model::{Row, TableName}};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    pub table: TableName,
    /// Empty places and families select every place.
    pub places: BTreeSet<Vec<u8>>,
    pub families: BTreeSet<Vec<u8>>,
    pub filter: Option<Filter>,
    pub ids_only: bool,
}

impl Selection {
    /// Whether the selection names no place and no family, and so follows every place of its table: admission grants
    /// it only to the database's writer epoch.
    pub fn every_place(&self) -> bool { self.places.is_empty() && self.families.is_empty() }

    pub fn admits_place(&self, place: &[u8]) -> bool {
        self.every_place() || self.places.contains(place) || self.families.contains(rtdb_value::place::family_of(place))
    }

    pub fn matches(&self, row: &Row) -> bool {
        self.admits_place(&row.place) && self.filter.as_ref().is_none_or(|filter| filter.matches(row))
    }
}

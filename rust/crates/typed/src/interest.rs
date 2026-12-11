//! Passive place selection and change interest dependencies.

use std::collections::{BTreeMap, BTreeSet};

use bincode::Options;
use rtdb_index::witness::{DerivedFootprint, WitnessEvidence};
use rtdb_value::{coord::TimedCut, error::{Anomaly, Result}, labels::ReaderScope, timestamp::Timestamp};

use crate::{filter::{Filter, Predicate, ValidSelect, WitnessSelection}, model::{Defined, Row, TableName}, read::{self, SectionSource}, summary_witness::SummaryWitness};

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Selection {
    pub table: TableName,
    /// Empty places and families select every place.
    pub places: BTreeSet<Vec<u8>>,
    pub families: BTreeSet<Vec<u8>>,
    pub filter: Option<Filter>,
    pub ids_only: bool,
}

/// A selection whose destinations are resolved at registration under the interest's authority.
pub struct IndexedSelection {
    predicate: Predicate,
    ids_only: bool,
}

impl IndexedSelection {
    pub fn new(selection: Selection) -> Option<Self> {
        let Selection { table, places, families, filter, ids_only } = selection;
        let predicate = Predicate { table, places, families, filter, valid: ValidSelect::All };
        predicate.memberships().next()?;
        Some(Self { predicate, ids_only })
    }

    pub fn predicate(&self) -> &Predicate { &self.predicate }

    pub async fn capture<S: SectionSource>(
        self, source: &S, definitions: &BTreeMap<TableName, Defined>, cut: TimedCut, incarnation: u64,
        scope: &ReaderScope, now: Timestamp, positioned: bool, budget: &mut S::Budget,
    ) -> Result<WitnessInterest> {
        let predicate = self.predicate;
        let defined = definitions.get(&predicate.table).ok_or_else(|| read::unknown_table(&predicate.table))?;
        predicate.check_read(&defined.def).map_err(|detail| Anomaly::from_code(crate::errors::INVALID_PREDICATE, detail))?;
        let (places, dependencies) = read::resolve_place_set(source, definitions, &predicate, cut, scope, budget).await?;
        let footprint = dependencies.into_iter().fold(DerivedFootprint::place_selection(), DerivedFootprint::with_membership);
        let evidence = WitnessEvidence::new(cut, incarnation, scope, WitnessSelection::from(&predicate), footprint, now);
        let rows = (positioned && !places.is_empty()).then(|| Selection {
            table: predicate.table.clone(), places, families: BTreeSet::new(), filter: predicate.row_filter().cloned(), ids_only: self.ids_only,
        });
        Ok(WitnessInterest { evidence, rows })
    }
}

impl Selection {
    pub fn predicate(&self) -> Predicate {
        Predicate { table: self.table.clone(), places: self.places.clone(), families: self.families.clone(), valid: ValidSelect::All, filter: self.filter.clone() }
    }

    pub fn literal_union(&self) -> Option<Self> {
        let predicate = self.predicate().literal_union()?;
        Some(Self { table: predicate.table, places: predicate.places, families: predicate.families, filter: predicate.filter, ids_only: self.ids_only })
    }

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

/// One family of whole-row images, with no row predicate or valid-time projection.
pub struct PlaceFamilyRows(Selection);

impl PlaceFamilyRows {
    pub fn new(table: TableName, family: Vec<u8>) -> Option<Self> {
        if family.len() > usize::from(u16::MAX) || rtdb_value::place::family_of(&family) != family.as_slice() {
            return None;
        }
        Some(Self(Selection {
            table, places: BTreeSet::new(), families: BTreeSet::from([family]), filter: None, ids_only: false,
        }))
    }

    pub fn selection(&self) -> &Selection { &self.0 }
}

/// A live dependency and, for a positioned feed, the rows it can deliver.
pub struct WitnessInterest {
    pub evidence: WitnessEvidence<WitnessSelection, SummaryWitness>,
    rows: Option<Selection>,
}

impl WitnessInterest {
    /// The retained evidence and row projection are both charged to the feed's residency limit.
    pub fn captured_bytes(&self) -> Result<usize> {
        let encoding = rtdb_index::witness::witness_encoding();
        let sized = || -> bincode::Result<u64> {
            let evidence = encoding.serialized_size(&self.evidence)?;
            let rows = self.rows.as_ref().map(|rows| encoding.serialized_size(rows)).transpose()?.unwrap_or(0);
            Ok(evidence.saturating_add(rows))
        };
        sized().map(|bytes| usize::try_from(bytes).unwrap_or(usize::MAX))
            .map_err(|_| <rtdb_index::read_token::DerivedReadToken as rtdb_index::read_token::TokenPayload>::invalid())
    }

    pub fn new(evidence: WitnessEvidence<WitnessSelection, SummaryWitness>, filter: Option<Filter>, positioned: bool) -> Self {
        let selection = evidence.selection();
        let rows = positioned.then(|| {
            let (places, families) = match evidence.footprint().membership_destinations() {
                Some(places) if places.is_empty() => return None,
                Some(places) => (places, BTreeSet::new()),
                None => (selection.places.clone(), selection.families.clone()),
            };
            Some(Selection { table: selection.table.clone(), places, families, filter, ids_only: false })
        }).flatten();
        Self { evidence, rows }
    }

    pub fn rows(&self) -> Option<&Selection> { self.rows.as_ref() }

    /// A partial position at the invalidating commit still owes the rest of that commit.
    pub fn drained(&self, position: u64, partial: bool, observed: u64) -> bool {
        self.rows.is_none() || position > observed || (position == observed && !partial)
    }
}

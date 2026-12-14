//! Passive place selection and change interest dependencies.

use std::collections::{BTreeMap, BTreeSet};

use bincode::Options;
use rtdb_index_witness::witness::{DerivedFootprint, WitnessEvidence};
use rtdb_value::{coord::TimedCut, error::{Anomaly, Result}, hash::Digest, labels::ReaderScope, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};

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
        let (places, dependencies) = read::resolve_place_set(source, definitions, &predicate, cut, scope, budget, None).await?;
        let footprint = dependencies.into_iter().fold(DerivedFootprint::place_selection(), DerivedFootprint::with_membership);
        let evidence = WitnessEvidence::new(cut, incarnation, scope, WitnessSelection::from(&predicate), footprint, now);
        let rows = (positioned && !places.is_empty()).then(|| Selection {
            table: predicate.table.clone(), places, families: BTreeSet::new(), filter: predicate.row_filter().cloned(), ids_only: self.ids_only,
        });
        Ok(WitnessInterest { evidence, rows })
    }

    /// Open the same scoped membership ranges as a live interest, but attest their state at this exact cut.
    pub async fn registry_at<S: SectionSource>(
        &self, source: &S, definitions: &BTreeMap<TableName, Defined>, cut: TimedCut,
        scope: &ReaderScope, budget: &mut S::Budget,
    ) -> Result<RegistrySelection> {
        let predicate = &self.predicate;
        let defined = definitions.get(&predicate.table).ok_or_else(|| read::unknown_table(&predicate.table))?;
        predicate.check_read(&defined.def).map_err(|detail| Anomaly::from_code(crate::errors::INVALID_PREDICATE, detail))?;
        let encoding = rtdb_index_witness::witness::witness_encoding();
        let mut digest = Sha256::new_with_prefix(b"rtdb.changes.registry\x01");
        let invalid = <rtdb_index::read_token::DerivedReadToken as rtdb_index::read_token::TokenPayload>::invalid;
        let identity = encoding.serialize(&(predicate, self.ids_only, scope.read_fingerprint())).map_err(|_| invalid())?;
        digest.update((identity.len() as u64).to_le_bytes());
        digest.update(identity);
        let (places, _) = read::resolve_place_set(source, definitions, predicate, cut, scope, budget, Some(&mut digest)).await?;
        let rows = (!places.is_empty()).then(|| Selection {
            table: predicate.table.clone(), places, families: BTreeSet::new(), filter: predicate.row_filter().cloned(), ids_only: self.ids_only,
        });
        Ok(RegistrySelection { digest: digest.finalize().into(), rows })
    }
}

pub struct RegistrySelection {
    digest: Digest,
    rows: Option<Selection>,
}

pub struct RegistrySnapshot {
    pin: RegistryPin,
    selections: BTreeMap<u64, RegistrySelection>,
}

impl RegistrySnapshot {
    pub fn new(cut: TimedCut, selections: BTreeMap<u64, RegistrySelection>) -> Self {
        let mut digest = Sha256::new_with_prefix(b"rtdb.changes.registry-snapshot\x01");
        digest.update(cut.basis.database_id());
        for (&id, selection) in &selections {
            digest.update(id.to_le_bytes());
            digest.update(selection.digest);
        }
        let pin = RegistryPin { cut, digest: digest.finalize().into() };
        Self { pin, selections }
    }

    pub fn rows(&self, id: u64) -> Option<&Selection> {
        self.selections.get(&id).and_then(|selection| selection.rows.as_ref())
    }
}

/// A scoped registry observation at a complete cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegistryPin {
    pub cut: TimedCut,
    pub digest: Digest,
}

pub struct IndexedChangeWindow {
    pub opening: RegistrySnapshot,
    pub through: TimedCut,
    pub changed: Option<RegistryPin>,
}

/// The indexed read opens at most this many further registry cuts per request.
pub const INDEXED_CHANGE_WINDOW: u64 = 64;

pub trait RegistryHistory {
    fn capture(&mut self, position: u64) -> impl Future<Output = Result<RegistrySnapshot>> + Send;
}

/// The caller supplies exact, retained and masked registry snapshots on one line. Both engines use this
/// comparison before projecting any row events. Returning to the original membership later cannot hide a change.
pub async fn indexed_change_window(
    after: u64, through: u64, expected: Option<Digest>, history: &mut (impl RegistryHistory + Send),
) -> Result<IndexedChangeWindow> {
    use rtdb_index::read_token::{DerivedReadToken, TokenPayload};

    let opening = history.capture(after).await?;
    if opening.pin.cut.basis.position() != after || through < after || expected.is_some_and(|digest| digest != opening.pin.digest) {
        return Err(DerivedReadToken::invalid());
    }
    let mut through_cut = opening.pin.cut;
    let mut changed = None;
    if through > after {
        for position in (after + 1)..=through.min(after.saturating_add(INDEXED_CHANGE_WINDOW)) {
            let snapshot = history.capture(position).await?;
            if snapshot.pin.cut.basis != rtdb_value::coord::Cut::new(opening.pin.cut.basis.database_id(), position) {
                return Err(DerivedReadToken::invalid());
            }
            if snapshot.pin.digest != opening.pin.digest {
                changed = Some(snapshot.pin);
                break;
            }
            through_cut = snapshot.pin.cut;
        }
    }
    Ok(IndexedChangeWindow { opening, through: through_cut, changed })
}

impl IndexedChangeWindow {
    /// Attach affirmative coverage only within the witnessed prefix. A shorter row page defers the terminal frame.
    pub fn frontier(&self, cut: TimedCut) -> Option<(RegistryPin, Option<RegistryPin>)> {
        let after = self.opening.pin.cut.basis;
        if cut.basis.database_id() != after.database_id() || cut.basis < after || cut.basis > self.through.basis {
            return None;
        }
        let pin = RegistryPin { cut, digest: self.opening.pin.digest };
        Some((pin, self.changed.filter(|_| cut == self.through)))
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
        use rtdb_index_witness::witness::witness_encoding;
        let sized = || -> bincode::Result<u64> {
            let evidence = witness_encoding().serialized_size(&self.evidence)?;
            let rows = self.rows.as_ref().map(|rows| witness_encoding().serialized_size(rows)).transpose()?.unwrap_or(0);
            Ok(evidence.saturating_add(rows))
        };
        sized().map(|bytes| usize::try_from(bytes).unwrap_or(usize::MAX))
            .map_err(|_| <rtdb_index::read_token::DerivedReadToken as rtdb_index::read_token::TokenPayload>::invalid())
    }

    pub fn new(evidence: WitnessEvidence<WitnessSelection, SummaryWitness>, filter: Option<Filter>, positioned: bool) -> Self {
        if evidence.footprint().live_summary().is_some_and(|(_, summary)| matches!(summary, SummaryWitness::EmptyRange { .. })) {
            return Self { evidence, rows: None };
        }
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

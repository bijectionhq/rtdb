//! Passive place selection and change interest dependencies.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scan;
pub use scan::told_through;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interest_step;

use std::collections::{BTreeMap, BTreeSet};

use bincode::Options;
use rtdb_index_witness::witness::{DerivedFootprint, WitnessEvidence};
use {rtdb_value::{coord::TimedCut, error::{Anomaly, Result}, hash::Digest, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};
use sha2::{Digest as _, Sha256};

use crate::{filter::{Filter, NamedPlaces, Predicate, ValidSelect, WitnessSelection, places::{self, Stands}}, model::{Defined, Row, TableDef, TableName}, read::{self, SectionSource}, summary_witness::SummaryWitness};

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
    predicate: Predicate,
    projection: ChangeProjection,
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

/// The live dependency of an indexed selection, resolved under the scope at the cut of `source`.
#[allow(clippy::too_many_arguments)]
pub async fn capture_interest<S: SectionSource>(
    selection: IndexedSelection, source: &S, definitions: &BTreeMap<TableName, Defined>, cut: TimedCut, incarnation: u64,
    scope: &ScopeFilter, now: Timestamp, positioned: bool, budget: &mut S::Budget,
) -> Result<WitnessInterest> {
    let IndexedSelection { predicate, projection } = selection;
    let defined = definitions.get(&predicate.table).ok_or_else(|| read::unknown_table(&predicate.table))?;
    projection.check(&defined.def)?;
    predicate.check_read(&defined.def).map_err(|detail| Anomaly::from_code(crate::errors::INVALID_PREDICATE, detail))?;
    let (places, dependencies) = read::resolve_place_set(source, definitions, &predicate, cut, scope, budget, None).await?;
    let footprint = dependencies.into_iter().fold(DerivedFootprint::place_selection(), DerivedFootprint::with_membership);
    let evidence = WitnessEvidence::new(cut, incarnation, scope, WitnessSelection::from(&predicate), footprint, now);
    let rows = if positioned { predicate.at(places).map(|rows| Selection::of(rows, projection)) } else { None };
    Ok(WitnessInterest { evidence, rows })
}

/// Open the same scoped membership ranges as a live interest, but attest their state at this exact cut.
pub async fn registry_at<S: SectionSource>(
    selection: &IndexedSelection, source: &S, definitions: &BTreeMap<TableName, Defined>, cut: TimedCut,
    scope: &ScopeFilter, budget: &mut S::Budget,
) -> Result<RegistrySelection> {
    let IndexedSelection { predicate, projection } = selection;
    let defined = definitions.get(&predicate.table).ok_or_else(|| read::unknown_table(&predicate.table))?;
    projection.check(&defined.def)?;
    predicate.check_read(&defined.def).map_err(|detail| Anomaly::from_code(crate::errors::INVALID_PREDICATE, detail))?;
    let encoding = rtdb_index_witness::witness::witness_encoding();
    let mut digest = Sha256::new_with_prefix(b"rtdb.changes.registry\x01");
    let invalid = <rtdb_index::read_token::DerivedReadToken as rtdb_index::read_token::TokenPayload>::invalid;
    let identity = encoding.serialize(&(predicate, projection, scope.read_fingerprint())).map_err(|_| invalid())?;
    digest.update((identity.len() as u64).to_le_bytes());
    digest.update(identity);
    let (places, _) = read::resolve_place_set(source, definitions, predicate, cut, scope, budget, Some(&mut digest)).await?;
    let rows = predicate.at(places).map(|rows| Selection::of(rows, projection.clone()));
    Ok(RegistrySelection { digest: digest.finalize().into(), rows })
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
    /// The inherited cursor whose birth must prove a skipped range.
    pub comparison_birth: Option<TimedCut>,
    pub through: TimedCut,
    pub changed: Option<RegistryPin>,
}

/// The indexed read opens at most this many further registry cuts per request.
pub const INDEXED_CHANGE_WINDOW: u64 = 64;

pub trait RegistryHistory {
    /// The last reserved version before the next local frame. Only the
    /// inherited cut of a historical fork can skip a range of numbers.
    fn comparison_base(&self, after: u64) -> u64;
    fn capture(&mut self, position: u64) -> impl Future<Output = Result<RegistrySnapshot>> + Send;
}

/// The caller supplies exact, retained and masked registry snapshots on one line. Both engines use this
/// comparison before projecting any row events. Returning to the original membership later cannot hide a change.
pub async fn indexed_change_window(
    after: u64, through: u64, expected: Option<Digest>, history: &mut (impl RegistryHistory + Send),
) -> Result<IndexedChangeWindow> {
    use rtdb_index::read_token::{DerivedReadToken, TokenPayload};

    let opening = history.capture(after).await?;
    let same = expected.map(|digest| digest == opening.pin.digest);
    if !interest_step::opening_stands(opening.pin.cut.basis.position(), after, through, same) {
        return Err(DerivedReadToken::invalid());
    }
    let mut through_cut = opening.pin.cut;
    let mut changed = None;
    let base = history.comparison_base(after).min(through);
    if base < after { return Err(DerivedReadToken::invalid()); }
    let mut compared = base;
    while let Some(position) = scan::next(base, compared, through, INDEXED_CHANGE_WINDOW) {
        let snapshot = history.capture(position).await?;
        let at = snapshot.pin.cut.basis;
        if !interest_step::is_next(at.database_id() == opening.pin.cut.basis.database_id(), at.position(), position) {
            return Err(DerivedReadToken::invalid());
        }
        if snapshot.pin.digest != opening.pin.digest {
            changed = Some(snapshot.pin);
            break;
        }
        through_cut = snapshot.pin.cut;
        compared = position;
    }
    let comparison_birth = (base > after).then_some(opening.pin.cut);
    Ok(IndexedChangeWindow { opening, comparison_birth, through: through_cut, changed })
}

impl IndexedChangeWindow {
    /// Attach affirmative coverage only within the witnessed prefix. A shorter row page defers the terminal frame.
    pub fn frontier(&self, cut: TimedCut) -> Option<(RegistryPin, Option<RegistryPin>)> {
        let after = self.opening.pin.cut.basis;
        if after.order(cut.basis).is_none_or(std::cmp::Ordering::is_gt)
            || cut.basis.order(self.through.basis).is_none_or(std::cmp::Ordering::is_gt)
        {
            return None;
        }
        let pin = RegistryPin { cut, digest: self.opening.pin.digest };
        let tells = interest_step::tells_change(cut == self.through, self.changed.is_some());
        Some((pin, if tells { self.changed } else { None }))
    }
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
    fn of(rows: Predicate, projection: ChangeProjection) -> Self {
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

/// One family of whole-row images, with no row predicate or valid-time projection.
pub struct PlaceFamilyRows(Selection);

impl PlaceFamilyRows {
    pub fn new(table: TableName, family: Vec<u8>) -> Option<Self> {
        if !interest_step::names_family(family.len(), rtdb_value::place::family_of(&family) == family.as_slice()) {
            return None;
        }
        Some(Self(Selection {
            table, places: BTreeSet::new(), families: BTreeSet::from([family]), filter: None, projection: ChangeProjection::Full,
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
        let sized = || -> bincode::Result<usize> {
            let evidence = witness_encoding().serialized_size(&self.evidence)?;
            let rows = self.rows.as_ref().map(|rows| witness_encoding().serialized_size(rows)).transpose()?;
            Ok(interest_step::captured_bytes(evidence, rows))
        };
        sized().map_err(|_| <rtdb_index::read_token::DerivedReadToken as rtdb_index::read_token::TokenPayload>::invalid())
    }

    pub fn new(evidence: WitnessEvidence<WitnessSelection, SummaryWitness>, filter: Option<Filter>, positioned: bool) -> Self {
        let watches_empty = evidence.footprint().live_summary()
            .is_some_and(|(_, summary)| matches!(summary, SummaryWitness::EmptyRange { .. }));
        let positioned = interest_step::delivers_rows(positioned, watches_empty);
        let rows = positioned.then(|| {
            let selected = evidence.selection().predicate();
            match evidence.footprint().membership_destinations() {
                Some(places) => selected.at(places),
                None => Some(selected),
            }
        }).flatten().map(|rows| Selection::of(Predicate { filter, ..rows }, ChangeProjection::Full));
        Self { evidence, rows }
    }

    pub fn rows(&self) -> Option<&Selection> { self.rows.as_ref() }

    /// A partial position at the invalidating commit still owes the rest of that commit.
    pub fn drained(&self, position: u64, partial: bool, observed: u64) -> bool {
        self.rows.is_none() || scan::told_through(position, partial, observed)
    }
}

#[test]
fn registry_frontier_requires_both_bounds_on_the_same_database_line() {
    use rtdb_value::coord::Cut;

    let cut = |id, position| TimedCut { basis: Cut::new([id; 16], position), system_time: Timestamp(10) };
    let mut window = IndexedChangeWindow {
        opening: RegistrySnapshot::new(cut(1, 3), BTreeMap::new()),
        comparison_birth: None,
        through: cut(1, 5),
        changed: None,
    };
    assert!(window.frontier(cut(1, 2)).is_none());
    assert!(window.frontier(cut(1, 3)).is_some());
    assert!(window.frontier(cut(1, 5)).is_some());
    assert!(window.frontier(cut(1, 6)).is_none());
    assert!(window.frontier(cut(2, 4)).is_none());
    window.through = cut(2, 5);
    assert!(window.frontier(cut(1, 4)).is_none());
    assert!(window.frontier(cut(2, 4)).is_none());
}

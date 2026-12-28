//! Passive place selection and change interest dependencies.

use rtdb_typed_model::{
    filter::{Filter, Predicate, WitnessSelection},
    summary_witness::SummaryWitness,
};
use rtdb_changes::interest::{interest_step, scan, ChangeProjection, IndexedSelection, Selection};
use rtdb_schema::model::{Defined, TableName};

use std::collections::{BTreeMap, BTreeSet};

use bincode::Options;
use rtdb_index_witness::witness::{DerivedFootprint, WitnessEvidence};
use {rtdb_storage_encoding::{coord::TimedCut, hash::Digest}, rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};
use sha2::{Digest as _, Sha256};

use crate::sections::read::{self, SectionSource};

/// The live dependency of an indexed selection, resolved under the scope at the cut of `source`.
#[allow(clippy::too_many_arguments)]
pub async fn capture_interest<S: SectionSource>(
    selection: IndexedSelection, source: &S, definitions: &BTreeMap<TableName, Defined>, cut: TimedCut, incarnation: u64,
    scope: &ScopeFilter, now: Timestamp, positioned: bool, budget: &mut S::Budget,
) -> Result<WitnessInterest> {
    let IndexedSelection { predicate, projection } = selection;
    let defined = definitions.get(&predicate.table).ok_or_else(|| read::unknown_table(&predicate.table))?;
    projection.check(&defined.def)?;
    predicate.check_read(&defined.def).map_err(|detail| Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, detail))?;
    let (places, dependencies) = read::resolve_key_in(source, definitions, &predicate, cut, scope, budget, None).await?;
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
    predicate.check_read(&defined.def).map_err(|detail| Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, detail))?;
    let encoding = rtdb_index_witness::witness::witness_encoding();
    let mut digest = Sha256::new_with_prefix(b"rtdb.changes.registry\x01");
    let invalid = <rtdb_storage_encoding::read_token::DerivedReadToken as rtdb_storage_encoding::read_token::TokenPayload>::invalid;
    let identity = encoding.serialize(&(predicate, projection, scope.read_fingerprint())).map_err(|_| invalid())?;
    digest.update((identity.len() as u64).to_le_bytes());
    digest.update(identity);
    let (places, _) = read::resolve_key_in(source, definitions, predicate, cut, scope, budget, Some(&mut digest)).await?;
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
    use rtdb_storage_encoding::read_token::{DerivedReadToken, TokenPayload};

    let opening = history.capture(after).await?;
    let same = expected.map(|digest| digest == opening.pin.digest);
    if !interest_step::opening_stands(opening.pin.cut.basis.position(), after, through, same) {
        return Err(DerivedReadToken::invalid());
    }
    let mut through_cut = opening.pin.cut;
    let mut changed = None;
    let (base, comparison_birth) = interest_step::comparison_step(
        after, through, history.comparison_base(after), opening.pin.cut,
    ).ok_or_else(DerivedReadToken::invalid)?;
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

/// Whole-row images under one partition prefix, with no row predicate or valid-time projection.
pub struct PrefixRows(Selection);

impl PrefixRows {
    pub fn new(table: TableName, prefix: Vec<u8>) -> Option<Self> {
        if !interest_step::names_prefix(prefix.len()) {
            return None;
        }
        Some(Self(Selection {
            table, partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::from([prefix]), filter: None, projection: ChangeProjection::Full,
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
        sized().map_err(|_| <rtdb_storage_encoding::read_token::DerivedReadToken as rtdb_storage_encoding::read_token::TokenPayload>::invalid())
    }

    pub fn new(evidence: WitnessEvidence<WitnessSelection, SummaryWitness>, filter: Option<Filter>, positioned: bool) -> Self {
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
    use rtdb_storage_encoding::coord::Cut;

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

use crate::summary_witness::SummaryWitness;
use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}};

use bincode::Options;
use {rtdb_value::{coord::{TimedCut, Version}, error::{IncorrectKind, Kind, Result}, hash::Digest, id::TableRef, timestamp::Timestamp, key_id::KeyId}, rtdb_domain::scope::{ScopeFilter, RowAccess}};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use rtdb_index::{derive::signed, projection::VersionId, read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken, TokenPayload}, section::{SectionKey, Sign, WideSummary}, total};
use rtdb_index_witness::witness::{DerivedFootprint, WitnessEvidence, witness_encoding};
use crate::filter::{NamedPlaces, ValidSelect, WitnessSelection};
use crate::{
    filter::Keyset, index_projection::{Image, index_targets, section_key}, model::{Defined, F64, IndexKind, Row, TableDef, TableName},
    query::{AggregateFragment, Answer, Group, LeafOrder, Met, Nearness, Query, RankQuery, RankedPage, SectionPosition, Shape, SpatialProbe, leaf_place, leaf_walk::{self, LeafHead}},
    read::{KeyIndex, RankedPageSource, ReadSections, RowUnits, SectionSource, TypedAnswer, admitted_staged_rows, ordered_row_plan, primary_position, replay_ordered, replay_ranked, row_answer_with_staged},
    seek, total_basis::TotalBasis, total_rule::Carry, workspace::Workspace,
};
use rtdb_budget::admission::Admission;

mod early_page;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recordable;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod recorded_answer_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registry_reads;
use early_page::{ids_tell_how_far, through};
use recordable::{Asked, Compared, recordable};
use registry_reads::{Noted, Part, Sought, reads_what_is_named};

/// What `query` asks for, as far as holding its answer goes. `indexed` says that a registry names its places.
fn facts(query: &Query, indexed: bool) -> Asked {
    Asked {
        compared: match &query.shape {
            Shape::InstantSeries { .. } | Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::Total { .. }
            | Shape::Spatial { .. } | Shape::Vector { .. } | Shape::Text { .. } => Compared::Rows,
            Shape::CompleteCount | Shape::CompleteGroups { .. } | Shape::LiveMin { .. } => Compared::Committed,
            Shape::Count | Shape::Aggregate { .. } => Compared::Aggregate,
            Shape::Fuse { .. } => Compared::Fused { shared: query.shares_fuse_selection() },
            _ => Compared::Never,
        },
        every_place: query.predicate.every_place(),
        whole_series: query.is_all_place_series(),
        section_fits: query.admits_section(),
        resumes_section: query.section_after.is_some(),
        staged: !query.staged.is_empty(),
        bounded: indexed || query.predicate.closed_places().is_some(),
        stamped: matches!(query.shape, Shape::PrimaryRows { include_system_from: true, .. }),
    }
}

/// Authenticated recipe and digest of a complete logical answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedAnswer {
    witness: WitnessEvidence<WitnessSelection, SummaryWitness>,
    query: Query,
    digest: Digest,
    spans_places: bool,
    erasure: AnswerErasure,
    aggregate_page: bool,
    live_summary: Option<(SectionKey, SummaryWitness)>,
}

/// The retained part of an answer observation. It carries no replay operands or result values.
#[derive(Serialize, Deserialize)]
struct RecordedBody {
    witness: WitnessEvidence<WitnessSelection, SummaryWitness>,
    recipe: Digest,
    digest: Digest,
    spans_places: bool,
    erasure: AnswerErasure,
}

#[derive(Serialize)]
struct RecordedBodyRef<'a> {
    witness: &'a WitnessEvidence<WitnessSelection, SummaryWitness>,
    recipe: Digest,
    digest: Digest,
    spans_places: bool,
    erasure: &'a AnswerErasure,
}

fn witness_reads_held_images(witness: &WitnessEvidence<WitnessSelection, SummaryWitness>) -> bool {
    witness.selection().table.is_retention_hold()
        || witness.footprint().memberships().any(|membership| membership.section.table.is_retention_hold())
}

impl RecordedBody {
    fn open(handle: AnswerHandle, body: &[u8]) -> Result<(Self, RecordedKind)> {
        if AnswerHandle::from_body(handle.position, body) != handle {
            return Err(AnswerReadToken::invalid());
        }
        let (held, kind) = decode_recorded_body(body)?;
        if held.witness.cut().basis.position() != handle.position {
            return Err(AnswerReadToken::invalid());
        }
        Ok((held, kind))
    }

    fn reads_held_images(&self) -> bool {
        witness_reads_held_images(&self.witness)
    }
}

/// What a row page or a covered count read, for a recorded answer over it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RowEvidence {
    pub erasure: AnswerErasure,
    /// The page left keys that it did not look at, so it answers only up to the key that its cursor names.
    pub ended_early: bool,
}

impl From<AnswerErasure> for RowEvidence {
    fn from(erasure: AnswerErasure) -> Self { Self { erasure, ended_early: false } }
}

/// Payload-free subjects of the admitted data and registry inputs of an observation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerErasure {
    units: BTreeSet<KeyId>,
    versions: BTreeMap<TableRef, BTreeSet<VersionId>>,
}

impl AnswerErasure {
    pub fn intersects(
        &self, closed: impl Fn(&KeyId) -> bool, hidden: impl Fn(&TableRef, &VersionId) -> bool,
    ) -> bool {
        let unit_hit = self.units.iter().any(closed);
        let ver_hit = self.versions.iter().any(|(table, versions)| versions.iter().any(|version| hidden(table, version)));
        recorded_answer_step::erasure_intersects_check(unit_hit, ver_hit)
    }

    pub fn check(
        &self, closed: impl Fn(&KeyId) -> bool, hidden: impl Fn(&TableRef, &VersionId) -> bool,
    ) -> Result<()> {
        if self.intersects(closed, hidden) { return Err(AnswerReadToken::invalid()); }
        Ok(())
    }

    /// Whether it names a version of `table`.
    pub fn reads(&self, table: &TableRef) -> bool { self.versions.contains_key(table) }

    pub(crate) fn contains_unit(&self, unit: &KeyId) -> bool {
        self.units.contains(unit)
    }

    pub(crate) fn contains_version(&self, table: &TableRef, version: &VersionId) -> bool {
        self.versions.get(table).is_some_and(|versions| versions.contains(version))
    }

    pub(crate) fn add_units(&mut self, row: &Row, budget: &mut impl Admission) -> Result<()> {
        self.add_unit_refs(&row.units, budget)
    }

    pub(crate) fn add_unit_refs(&mut self, units: &BTreeSet<Vec<u8>>, budget: &mut impl Admission) -> Result<()> {
        for unit in units {
            self.add_unit_digest(KeyId::of(unit), budget)?;
        }
        Ok(())
    }

    pub(crate) fn add_unit_digest(&mut self, unit: KeyId, budget: &mut impl Admission) -> Result<()> {
        if !self.units.contains(&unit) {
            budget.charge(std::mem::size_of::<KeyId>() as u64)?;
            self.units.insert(unit);
        }
        Ok(())
    }

    pub(crate) fn add_version(&mut self, table: &TableRef, version: VersionId, units: &BTreeSet<Vec<u8>>, budget: &mut impl Admission) -> Result<()> {
        self.add_version_id(table, version, budget)?;
        self.add_unit_refs(units, budget)
    }

    /// Record a signed version when its table has no attached units.
    pub fn add_version_id(&mut self, table: &TableRef, version: VersionId, budget: &mut impl Admission) -> Result<()> {
        if self.versions.entry(table.clone()).or_default().insert(version) {
            budget.charge(std::mem::size_of::<VersionId>() as u64)?;
        }
        Ok(())
    }
}

/// The handle and the caller's replay input. Only the handle is in the token envelope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnswerObservation {
    pub sealed: Vec<u8>,
    pub recipe: Vec<u8>,
}

impl AnswerObservation {
    pub fn guard(self) -> crate::submit::Guard {
        crate::submit::Guard::Answer { sealed: self.sealed, recipe: self.recipe }
    }
}

const HELD_ENCODING: &[u8] = b"rtdb.held-answer\x04";
const AGGREGATE_PAGE_ENCODING: &[u8] = b"rtdb.held-answer.aggregate\x04";
const LIVE_AGGREGATE_ENCODING: &[u8] = b"rtdb.held-answer.live-aggregate\x01";
const HELD_ERASURE_PREMISE: &[u8] = b"rtdb.held-answer.hold-attachments\x01";
const RECIPE_ENCODING: &[u8] = b"rtdb.answer-recipe\x03";
const LIVE_AGGREGATE_RECIPE: &[u8] = b"rtdb.answer-recipe.live-aggregate\x02";

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecordedKind {
    Ordinary,
    AggregatePage,
    LiveAggregate,
}

pub fn recipe_digest(recipe: &[u8]) -> Digest {
    Sha256::new_with_prefix(b"rtdb.read/answer-recipe-digest/v1\0").chain_update(recipe).finalize().into()
}

/// A visible slice and the spatial tie breakers supplied by its originating put.
type ReplaySlice<'a> = (&'a Row, (Version, u64));

/// A ranked resume without its physical origin: score, spatial cell, id and place.
type LogicalPosition<'a> = (F64, u64, &'a [u8], &'a [u8]);

struct ProjectedColumns<'a>(&'a BTreeMap<String, crate::model::Value>);

impl Serialize for ProjectedColumns<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let len = self.0.values().filter(|value| !value.is_null()).count();
        let mut map = serializer.serialize_map(Some(len))?;
        for (name, value) in self.0 {
            if !value.is_null() {
                map.serialize_entry(name, value)?;
            }
        }
        map.end()
    }
}

/// Borrows a [`Row`] while omitting null columns during serialization, matching an owned null-stripped [`Row`] bit-for-bit without cloning.
#[derive(Serialize)]
struct ProjectedRow<'a> {
    id: &'a Vec<u8>,
    place: &'a Vec<u8>,
    units: &'a BTreeSet<Vec<u8>>,
    valid: crate::model::ValidTime,
    expires: Option<i64>,
    columns: ProjectedColumns<'a>,
}

impl<'a> ProjectedRow<'a> {
    #[inline]
    fn new(row: &'a Row) -> Self {
        let Row { id, place, units, valid, expires, columns } = row;
        Self { id, place, units, valid: *valid, expires: *expires, columns: ProjectedColumns(columns) }
    }
}

#[derive(Serialize)]
enum AnswerValue<'a> {
    Rows { rows: Vec<ProjectedRow<'a>>, resume: &'a Option<Keyset> },
    Count(u64),
    Groups(Cow<'a, [Group]>),
    Total { count: u64, sums: &'a [i128] },
    // The same prefix can name a hit or a work cut past every slice of the identity.
    Spatial { rows: Vec<(ProjectedRow<'a>, F64)>, resume: Option<(LogicalPosition<'a>, i64)> },
    SectionRows { rows: Vec<ProjectedRow<'a>>, position: &'a SectionPosition },
    Vector { rows: Vec<(ProjectedRow<'a>, F64)>, resume: Option<LogicalPosition<'a>>, served: VectorReport },
    AggregatePage { fragment: &'a AggregateFragment, position: Option<&'a SectionPosition> },
    Fused { rows: Vec<(&'a TableName, ProjectedRow<'a>, F64, &'a [Option<u32>])>,
        resume: Option<&'a crate::query::RankedPosition>, served: Vec<Option<VectorReport>>, truncated: &'a [bool] },
}

/// Observations in query order, including component observations for fused pages.
pub struct PageRecords<T> {
    pub answers: Vec<Option<T>>,
    pub components: BTreeMap<usize, Vec<Option<T>>>,
}

impl crate::read::ReadResult {
    fn validate_fuse_len(&self, queries: &[Query]) -> Result<()> {
        if queries.len() != self.answers.len() { return Err(AnswerReadToken::invalid()); }
        Ok(())
    }

    fn validate_fuse_slot(
        &self, index: usize, query: &Query, answer: &TypedAnswer,
        inputs: &mut std::collections::btree_map::Iter<'_, usize, Vec<TypedAnswer>>,
    ) -> Result<()> {
        match (&query.shape, &answer.answer) {
            (Shape::Fuse { components, .. }, Answer::Fused { footprints, .. }) => {
                let Some((&slot, windows)) = inputs.next() else { return Err(AnswerReadToken::invalid()); };
                if recorded_answer_step::fuse_pairing_slot_mismatch(
                    slot != index,
                    windows.len() != components.len(),
                    footprints.len() != windows.len(),
                    windows.iter().zip(footprints).any(|(window, footprint)| window.read_footprint() != Some(footprint)),
                ) {
                    return Err(AnswerReadToken::invalid());
                }
                Ok(())
            }
            (Shape::Fuse { .. }, _) | (_, Answer::Fused { .. }) => Err(AnswerReadToken::invalid()),
            _ => Ok(()),
        }
    }

    fn validate_fuse_pairing(&self, queries: &[Query]) -> Result<()> {
        self.validate_fuse_len(queries)?;
        let mut inputs = self.fuse_inputs.iter();
        for (index, (query, answer)) in queries.iter().zip(&self.answers).enumerate() {
            self.validate_fuse_slot(index, query, answer, &mut inputs)?;
        }
        if inputs.next().is_some() { return Err(AnswerReadToken::invalid()); }
        Ok(())
    }

    /// Capture dependencies before releasing the source. The engine chooses how to retain each observation.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_pages<S: SectionSource, T>(
        &self, source: &S, budget: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, cut: TimedCut,
        incarnation: u64, scope: &ScopeFilter, queries: &[Query], record_answers: bool,
        mut retain: impl FnMut(RecordedAnswer) -> Result<T>,
    ) -> Result<PageRecords<T>> {
        let mut records = PageRecords { answers: Vec::new(), components: BTreeMap::new() };
        if !record_answers { return Ok(records); }
        self.validate_fuse_pairing(queries)?;
        records.answers.reserve(queries.len());
        for (index, (query, answer)) in queries.iter().zip(&self.answers).enumerate() {
            let recorded = RecordedAnswer::record(source, budget, definitions, cut, incarnation, scope, query, answer).await?;
            if recorded.is_none() && let Some(queries) = query.fuse_queries() {
                let inputs = self.fuse_inputs.get(&index).ok_or_else(AnswerReadToken::invalid)?;
                let mut components = Vec::with_capacity(inputs.len());
                for (component, input) in queries.zip(inputs) {
                    let record = RecordedAnswer::record(source, budget, definitions, cut, incarnation, scope, &component, input).await?;
                    components.push(record.map(&mut retain).transpose()?);
                }
                records.components.insert(index, components);
            }
            records.answers.push(recorded.map(&mut retain).transpose()?);
        }
        Ok(records)
    }
}

/// Whether an answer to `query` can be held. The rows of a page with system times are gathered as for a held one, and the
/// capture then leaves the page out ([`holds`]).
pub fn can_record(query: &Query) -> bool {
    recordable(Asked { stamped: false, ..facts(query, query.predicate.has_membership()) }, false)
}

/// Which answers can carry a record on the wire. The enclosing read decides
/// whether to capture it. An early storage-key page can lack a replayable bound.
pub fn recordable_page(query: &Query, aggregate_page: bool) -> bool {
    holds(query, query.predicate.has_membership(), aggregate_page)
}

/// Whether an answer to `query` is held. `aggregate_page` says that it is a page of an aggregate.
pub(crate) fn holds(query: &Query, indexed: bool, aggregate_page: bool) -> bool { recordable(facts(query, indexed), aggregate_page) }

/// Recognizes the envelope of a stored answer body.
pub fn is_recorded_body(body: &[u8]) -> bool {
    let body = body.strip_prefix(HELD_ERASURE_PREMISE).unwrap_or(body);
    [HELD_ENCODING, AGGREGATE_PAGE_ENCODING, LIVE_AGGREGATE_ENCODING].iter().any(|tag| body.starts_with(tag))
}

pub fn recorded_erasure(body: &[u8]) -> Result<(TimedCut, AnswerErasure)> {
    let (held, _) = decode_recorded_body(body)?;
    Ok((held.witness.cut(), held.erasure))
}

/// A recognized answer with obsolete hold attachments must be retired during purge.
pub fn recorded_erasure_for_purge(body: &[u8]) -> Result<Option<(TimedCut, AnswerErasure)>> {
    if body.starts_with(HELD_ERASURE_PREMISE) {
        return recorded_erasure(body).map(Some);
    }
    let (held, _) = decode_tagged_recorded_body(body)?;
    if held.reads_held_images() { return Ok(None); }
    Ok(Some((held.witness.cut(), held.erasure)))
}

impl RecordedAnswer {
    fn admits_dependency(query: &Query, footprint: &DerivedFootprint<SummaryWitness>, captured: Timestamp) -> bool {
        let is_place_set = matches!(query.predicate.filter, Some(crate::filter::Filter::PlaceSet { .. }));
        if !recorded_answer_step::admits_place_set_dependency(is_place_set, query.predicate.families.len()) {
            return false;
        }
        if !can_record(query) { return false; }
        let selectors: Vec<_> = query.predicate.memberships()
            .map(|(family, membership)| (family, membership.registry, membership.registry.table.table_ref(), membership.selector))
            .collect();
        let Ok(ranges) = selectors.iter().map(|(_, registry, _, selector)| selector.key_range(&registry.place))
            .collect::<Result<Vec<_>>>() else { return false };
        let sought: Vec<_> = selectors.iter().zip(&ranges).map(|((family, registry, table, _), (start, end))| {
            let during = crate::read::membership_valid(registry, captured).section_window();
            Sought {
                part: Part {
                    schema: table.schema.as_bytes(), table: table.table.as_bytes(), place: &registry.place, family,
                    keys: (start, end),
                },
                during: (during.from, during.to),
            }
        }).collect();
        let noted: Vec<_> = footprint.memberships().map(|noted| Noted {
            part: Part {
                schema: noted.section.table.schema.as_bytes(), table: noted.section.table.table.as_bytes(), place: &noted.place,
                family: &noted.family, keys: (&noted.range.0, &noted.range.1),
            },
            during: noted.valid.map(|during| (during.from, during.to)),
        }).collect();
        reads_what_is_named(&sought, &noted)
    }

    pub async fn record<S: SectionSource>(
        source: &S, budget: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, cut: TimedCut,
        incarnation: u64, scope: &ScopeFilter, query: &Query, answer: &TypedAnswer,
    ) -> Result<Option<Self>> {
        let Some(mut recorded) = Self::capture(cut, incarnation, scope, query, answer)? else { return Ok(None); };
        let reuse = recorded_answer_step::can_reuse_count_erasure(
            matches!(query.shape, Shape::Count | Shape::CompleteCount),
            query.predicate.closed_places().is_some(),
            query.predicate.table.is_retention_hold(),
            query.staged.is_empty(),
            query.section_after.is_none(),
            answer.row_erasure.is_some(),
        );
        recorded.erasure = if reuse && let Some(RowEvidence { erasure, .. }) = &answer.row_erasure {
            for versions in erasure.versions.values() {
                budget.charge(versions.len().saturating_mul(std::mem::size_of::<VersionId>()) as u64)?;
            }
            erasure.clone()
        } else {
            recorded.capture_erasure(source, budget, definitions, scope).await?
        };
        Ok(Some(recorded))
    }

    /// The observation of `answer` alone, without the rows whose erase ends it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn observed(
        cut: TimedCut, incarnation: u64, scope: &ScopeFilter, query: &Query, answer: &TypedAnswer,
    ) -> Result<Option<Self>> { Self::capture(cut, incarnation, scope, query, answer) }

    fn capture_early_query(query: &Query, answer: &TypedAnswer) -> Option<Option<Query>> {
        if !answer.row_erasure.as_ref().is_some_and(|evidence| evidence.ended_early) {
            return Some(None);
        }
        through_cursor(query, &answer.answer).filter(|q| q.check(&answer.def).is_ok()).map(Some)
    }

    fn capture_digest(query: &Query, answer: &TypedAnswer, early: bool) -> Result<Option<Digest>> {
        if matches!(query.shape, Shape::InstantSeries { .. }) {
            return Ok(Some(answer.series_digest.ok_or_else(AnswerReadToken::invalid)?));
        }
        if early {
            let Answer::Rows { rows, .. } = &answer.answer else { return Ok(None); };
            let projected = rows.iter().map(|(row, _)| ProjectedRow::new(row)).collect();
            return value_digest(&AnswerValue::Rows { rows: projected, resume: &None }).map(Some);
        }
        digest(&answer.answer)
    }

    fn capture_footprint(answer: &TypedAnswer) -> DerivedFootprint<SummaryWitness> {
        answer.read_footprint().and_then(|footprint| footprint.derived.clone())
            .unwrap_or_else(DerivedFootprint::place_selection)
    }

    fn capture_live_summary(
        answer: &TypedAnswer, footprint: &DerivedFootprint<SummaryWitness>,
    ) -> Option<(SectionKey, SummaryWitness)> {
        if !matches!(answer.answer, Answer::Groups(_) | Answer::Total { .. }) { return None; }
        footprint.live_summary().map(|(section, summary)| (section.clone(), summary.clone()))
    }

    fn capture_query_with_predicate(query: &Query, predicate: crate::filter::Predicate) -> Query {
        let mut query = Query { predicate, ..query.clone() };
        if let Shape::Fuse { components, .. } = &mut query.shape {
            for component in components { component.predicate = query.predicate.clone(); }
        }
        query
    }

    fn is_ranked_or_fuse_shape(shape: &Shape) -> bool {
        matches!(shape, Shape::Spatial { .. } | Shape::Vector { .. } | Shape::Text { .. } | Shape::Fuse { .. })
    }

    fn is_spatial_shape(shape: &Shape) -> bool {
        matches!(shape, Shape::Spatial { .. })
    }

    fn capture_prepare(query: &Query, answer: &TypedAnswer) -> Option<(Option<Query>, DerivedFootprint<SummaryWitness>)> {
        let bounded = Self::capture_early_query(query, answer)?;
        let active = match &bounded { Some(q) => q, None => query };
        let footprint = Self::capture_footprint(answer);
        if recorded_answer_step::ranked_capture_refused(
            Self::is_ranked_or_fuse_shape(&active.shape), footprint.is_place_selection(),
        ) { return None; }
        Some((bounded, footprint))
    }

    pub(crate) fn capture(
        cut: TimedCut, incarnation: u64, scope: &ScopeFilter, query: &Query, answer: &TypedAnswer,
    ) -> Result<Option<Self>> {
        if !can_record(query) { return Ok(None); }
        let Some((bounded, footprint)) = Self::capture_prepare(query, answer) else { return Ok(None); };
        let (query, early) = match &bounded { Some(q) => (q, true), None => (query, false) };
        if !Self::admits_dependency(query, &footprint, cut.system_time) { return Ok(None); }
        let aggregate_page = matches!(answer.answer, Answer::SectionAggregate { .. });
        if !recordable_page(query, aggregate_page) || aggregate_page && footprint.is_place_selection() { return Ok(None); }
        Self::capture_finalize(cut, incarnation, scope, query, answer, footprint, early, aggregate_page)
    }

    #[allow(clippy::too_many_arguments)]
    fn capture_finalize(
        cut: TimedCut, incarnation: u64, scope: &ScopeFilter, query: &Query, answer: &TypedAnswer,
        footprint: DerivedFootprint<SummaryWitness>, early: bool, aggregate_page: bool,
    ) -> Result<Option<Self>> {
        let Some(digest) = Self::capture_digest(query, answer, early)? else { return Ok(None); };
        let live_summary = Self::capture_live_summary(answer, &footprint);
        let selection = WitnessSelection::from(&query.predicate);
        let mut predicate = selection.predicate();
        predicate.filter = query.predicate.row_filter().cloned();
        let witness = WitnessEvidence::new(cut, incarnation, scope, selection, footprint.into_answer_ranges(), cut.system_time);
        let spans_places = query.predicate.spans_places();
        let query = Self::capture_query_with_predicate(query, predicate);
        let erasure = if matches!(query.shape, Shape::InstantSeries { .. } | Shape::Rows { .. } | Shape::PrimaryRows { .. }) {
            let Some(evidence) = answer.row_erasure.clone() else { return Ok(None); };
            evidence.erasure
        } else {
            AnswerErasure::default()
        };
        Ok(Some(Self { witness, query, digest, spans_places, erasure, aggregate_page, live_summary }))
    }

    pub fn witness(&self) -> &WitnessEvidence<WitnessSelection, SummaryWitness> { &self.witness }

    pub fn query(&self) -> &Query { &self.query }

    pub fn erasure(&self) -> &AnswerErasure { &self.erasure }

    async fn capture_live_min_erasure<S: SectionSource>(
        &self, source: &S, defined: &Defined, column: &str, access: RowAccess<'_>, visibility: Option<&str>,
        erasure: &mut AnswerErasure, budget: &mut S::Budget,
    ) -> Result<()> {
        let Some((_, SummaryWitness::Minimum(minimum))) = &self.live_summary else { return Err(AnswerReadToken::invalid()); };
        let cut = self.witness.cut();
        let predicate = &self.query.predicate;
        let table = predicate.table.table_ref();
        for (version, (row, _)) in self.admitted_data_rows(source, defined, budget).await? {
            if recorded_answer_step::live_min_row_contributes(
                predicate.valid.admits(&row.valid), row.live_at(cut.system_time.0), predicate.matches(&row),
                access.admits(visibility.and_then(|c| row.scope_label(c))), minimum.contributes(row.columns.get(column)),
            ) {
                erasure.add_version(&table, version, &row.units, budget)?;
            }
        }
        Ok(())
    }

    fn collect_membership_keys<B: rtdb_budget::admission::Admission>(
        membership: &rtdb_index_witness::witness::MembershipRange,
        sections: &rtdb_index::section::IndexRead<'_>,
        at: Timestamp,
        budget: &mut B,
    ) -> Result<BTreeSet<Vec<u8>>> {
        let mut keys = BTreeSet::new();
        for key in membership.registry_keys_at(sections, at) {
            budget.charge((key.len() + std::mem::size_of::<Vec<u8>>()) as u64)?;
            keys.insert(key);
        }
        Ok(keys)
    }

    fn admit_membership_erasure<B: rtdb_budget::admission::Admission>(
        table: &TableRef,
        window: Option<(i64, i64)>,
        rows: Vec<crate::read::RowUnits>,
        erasure: &mut AnswerErasure,
        budget: &mut B,
    ) -> Result<()> {
        for row in rows {
            if recorded_answer_step::membership_window_overlaps(row.valid.from, row.valid.to, window) {
                erasure.add_version(table, row.version, &row.units, budget)?;
            }
        }
        Ok(())
    }

    async fn capture_erasure<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget, definitions: &BTreeMap<TableName, Defined>, scope: &ScopeFilter,
    ) -> Result<AnswerErasure> {
        let predicate = &self.query.predicate;
        let mut erasure = self.erasure.clone();
        let table = predicate.table.table_ref();
        let visibility = source.visibility_column(&table);
        let access = scope.for_table(visibility.is_some());
        if recorded_answer_step::needs_table_erasure(
            access == RowAccess::Hidden,
            matches!(self.query.shape, Shape::InstantSeries { .. } | Shape::Rows { .. } | Shape::PrimaryRows { .. }),
        ) {
            let defined = definitions.get(&predicate.table).ok_or_else(AnswerReadToken::invalid)?;
            self.capture_table_erasure(source, defined, &table, access, visibility, &mut erasure, budget).await?;
        }
        for membership in self.witness.footprint().memberships() {
            let table = &membership.section.table;
            if scope.for_table(source.visibility_column(table).is_some()) == RowAccess::Hidden { continue; }
            let typed = TableName::new(&table.schema, &table.table).ok_or_else(AnswerReadToken::invalid)?;
            let defined = definitions.get(&typed).ok_or_else(AnswerReadToken::invalid)?;
            let sections = source.sections(&membership.section, &rtdb_value::index_key::KeyRanges::from(&membership.range), &[], budget).await?;
            let read = sections.read();
            let keys = Self::collect_membership_keys(membership, &read, self.witness.cut().system_time, budget)?;
            let rows = source.row_units(defined, keys.iter().map(|key| seek::row_point(key)).collect(), budget).await?;
            Self::admit_membership_erasure(table, membership.valid.map(|w| (w.from, w.to)), rows, &mut erasure, budget)?;
        }
        Ok(erasure)
    }

    #[allow(clippy::too_many_arguments)]
    async fn capture_table_erasure<S: SectionSource>(
        &self, source: &S, defined: &Defined, table: &TableRef, access: RowAccess<'_>, visibility: Option<&str>,
        erasure: &mut AnswerErasure, budget: &mut S::Budget,
    ) -> Result<()> {
        if let Shape::LiveMin { column, .. } = &self.query.shape {
            self.capture_live_min_erasure(source, defined, column, access, visibility, erasure, budget).await?;
        } else {
            let rows = self.data_row_units(source, defined, budget).await?;
            for row in rows {
                if self.query.predicate.valid.admits(&row.valid) { erasure.add_version(table, row.version, &row.units, budget)?; }
            }
        }
        for row in self.staged_dependencies(access, visibility) {
            erasure.add_units(row, budget)?;
        }
        Ok(())
    }

    async fn minimum_data_rows<S: SectionSource>(
        &self, source: &S, defined: &Defined, index: &str, budget: &mut S::Budget,
    ) -> Result<Vec<(VersionId, crate::read::AdapterRow)>> {
        let Some((section, SummaryWitness::Minimum(minimum))) = &self.live_summary else { return Err(AnswerReadToken::invalid()); };
        let Some(IndexKind::Ordered { columns }) = defined.def.index(index).map(|definition| &definition.kind)
            else { return Err(AnswerReadToken::invalid()); };
        let predicate = &self.query.predicate;
        let cut = self.witness.cut();
        let footprint = self.witness.footprint();
        let destinations = footprint.membership_destinations();
        let ranges = footprint.ordered_ranges(section).filter(|range| {
            rtdb_value::index_key::split_ordered_place_cow(&range.0).is_some_and(|(place, _)| {
                destinations.as_ref().map_or_else(|| predicate.admits_place(&place), |places| places.contains(place.as_ref()))
            })
        }).filter_map(|range| minimum.contributor_range(range).transpose()).collect::<Result<Vec<_>>>()?;
        let temporal = crate::index_projection::ordered_slices(&defined.def).then_some((predicate.valid, cut.system_time.0));
        let entries = crate::read::index_entries(source, section, ranges, crate::read::Reach::Ranges, budget, temporal).await?;
        let keys = entries.into_iter().map(|entry| {
            rtdb_index::derive::entry_row(&entry, columns.len()).ok_or_else(AnswerReadToken::invalid)
        }).collect::<Result<BTreeSet<_>>>()?;
        let rows = source.rows(defined, keys.iter().map(|key| seek::row_point(key)).collect(), None, budget).await?;
        Ok(rows.into_iter().flatten().collect())
    }

    /// The rows whose erase ends this answer, without their columns: an answer stays as large as what it returns, however
    /// large the rows of its places are. A held copy belongs to the unit in its columns, so its read
    /// takes whole rows.
    async fn data_row_units<S: SectionSource>(
        &self, source: &S, defined: &Defined, budget: &mut S::Budget,
    ) -> Result<Vec<RowUnits>> {
        let predicate = &self.query.predicate;
        let Some(posting) = crate::read::query_posting(&self.query) else {
            let places = self.selected_places(source, budget).await?;
            return source.row_units(defined, places.iter().map(|place| seek::place_rows(place)).collect(), budget).await;
        };
        if predicate.table.is_retention_hold() {
            return Ok(self.admitted_data_rows(source, defined, budget).await?.into_iter()
                .map(|(version, (row, _))| RowUnits { version, valid: row.valid, units: row.units }).collect());
        }
        let destinations = self.witness.footprint().membership_destinations();
        let mut rows = crate::read::unit_row_units(source, defined, predicate, &posting, destinations.as_ref(), budget).await?;
        rows.retain(|row| row.units.contains(&posting.0));
        Ok(rows)
    }

    pub(crate) async fn admitted_data_rows<S: SectionSource>(
        &self, source: &S, defined: &Defined, budget: &mut S::Budget,
    ) -> Result<Vec<(VersionId, crate::read::AdapterRow)>> {
        if let Shape::LiveMin { index, .. } = &self.query.shape {
            return self.minimum_data_rows(source, defined, index, budget).await;
        }
        let predicate = &self.query.predicate;
        if let Some(unit) = crate::read::query_posting(&self.query) {
            let destinations = self.witness.footprint().membership_destinations();
            return Ok(crate::read::unit_rows(source, defined, predicate, &unit, destinations.as_ref(), budget).await?
                .into_iter().filter(|(_, (row, _))| unit.is_on(&predicate.table, row)).collect());
        }
        let places = self.selected_places(source, budget).await?;
        let ranges = places.iter().map(|place| seek::place_rows(place)).collect();
        Ok(source.rows(defined, ranges, None, budget).await?.into_iter().flatten().collect())
    }

    /// The places a held place selection reads: its membership destinations, or its explicit
    /// places and the places its families held at the cut. A unit selection has none.
    pub(crate) async fn selected_places<S: SectionSource>(
        &self, source: &S, budget: &mut S::Budget,
    ) -> Result<BTreeSet<Vec<u8>>> {
        let predicate = &self.query.predicate;
        if let Some(places) = self.witness.footprint().membership_destinations() {
            return Ok(places);
        }
        let (listed, families) = match predicate.named_places() {
            NamedPlaces::Listed(places) => return Ok(places.all().clone()),
            NamedPlaces::Families { listed, families } => (listed, families.all()),
            // An answer over every place, or over members that its witness does not hold, records no set of places.
            NamedPlaces::Every | NamedPlaces::Members => return Err(AnswerReadToken::invalid()),
        };
        let ranges = families.iter().map(|family| seek::family_entries(family)).collect();
        let keys = source.keys(KeyIndex::Places, &predicate.table, ranges, None, budget).await?;
        let mut places = listed.clone();
        places.extend(keys.into_iter().filter_map(|key| rtdb_value::index_key::split_ordered_place_cow(&key)
            .filter(|(place, _)| predicate.admits_place(place))
            .map(|(place, _)| place.into_owned())));
        Ok(places)
    }

    pub(crate) fn same_count_selection(&self, replay: &Self) -> bool {
        recorded_answer_step::same_count_selection_check(
            self.witness == replay.witness, self.query == replay.query, self.digest == replay.digest,
        )
    }

    pub fn is_aggregate_page(&self) -> bool { self.aggregate_page }

    /// One retained change window bounds negative-space validation, even for an empty answer.
    pub fn admits_series_replay(&self, through: u64) -> bool {
        recorded_answer_step::admits_series_replay_distance(
            through, self.witness.cut().basis.position(), crate::changes::CHANGE_WINDOW,
        )
    }

    pub fn agrees_series(&self, selected: &crate::read::series::Selection, time: Timestamp) -> bool {
        recorded_answer_step::agrees_series_matches(
            matches!(self.query.shape, Shape::InstantSeries { .. }),
            selected.digest == Some(self.digest),
            selected.holds_at(self.query.predicate.valid, time),
        )
    }

    pub fn requires_local_signed_replay(&self) -> bool {
        self.aggregate_page || matches!(self.query.shape, Shape::Vector { .. } | Shape::Text { .. } | Shape::Fuse { .. })
    }

    pub fn agrees_signed_answer(&self, answer: &Answer<crate::read::AdapterRow>) -> Result<bool> {
        Ok(digest(answer)? == Some(self.digest))
    }

    /// Ordering advances an implicit or moving clock. A fixed frame keeps its read-time clock.
    pub fn clock_at_ordering(&self, assigned: Timestamp) -> Timestamp {
        match self.query.shape {
            Shape::Total { frame: Some(frame), .. } if frame.moving_valid_time => assigned.max(frame.live_at),
            Shape::Total { frame: Some(frame), .. } => frame.live_at,
            _ => assigned,
        }
    }

    // Shared fusion has one overlay by construction. A staged document can
    // change the corpus before residual filtering, including on an empty page.
    fn staged_dependencies<'a, 'scope>(
        &'a self, access: RowAccess<'scope>, visibility: Option<&'scope str>,
    ) -> impl Iterator<Item = &'a Row> + use<'a, 'scope> {
        let predicate = &self.query.predicate;
        let staged = match &self.query.shape {
            Shape::Fuse { components, .. } => components.first().map(|component| &component.staged),
            _ => None,
        }.unwrap_or(&self.query.staged);
        admitted_staged_rows(staged, self.witness.cut().system_time, access, visibility)
            .filter(move |row| match self.query.shape {
                Shape::Text { .. } | Shape::Fuse { .. } => predicate.admits_place(&row.place) && predicate.valid.admits(&row.valid),
                _ => predicate.matches(row),
            })
    }

    pub fn staged_expired_at(&self, time: Timestamp, access: RowAccess<'_>, visibility: Option<&str>) -> bool {
        self.staged_dependencies(access, visibility).any(|row| !row.live_at(time.0))
    }

    /// Each visible slice retains the position and ordinal of the put that supplied it.
    pub fn agrees<'a>(
        &'a self, def: &'a TableDef, rows: impl Iterator<Item = ReplaySlice<'a>>, time: Timestamp,
        access: RowAccess<'a>, visibility: Option<&'a str>,
    ) -> Result<bool> {
        let rows = rows.filter(|(row, _)| recorded_answer_step::agrees_row_visible(
            self.query.reads_expiry(), row.live_at(time.0),
            access.admits(visibility.and_then(|column| row.scope_label(column))),
        ));
        if Self::is_spatial_shape(&self.query.shape) {
            return self.agrees_spatial(def, rows, time, access, visibility);
        }
        if self.replays_sections(def, access, visibility) { return Err(AnswerReadToken::invalid()); }
        if self.query.section_after.is_some() { return Ok(false); }
        let rows = rows.map(|(row, _)| row);
        let additions = admitted_staged_rows(&self.query.staged, time, access, visibility);
        let answer = row_answer_with_staged(&self.query, def, rows.map(|row| (row, &())), additions, &(), self.spans_places, &mut Workspace::unlimited())?;
        Ok(digest(&answer)? == Some(self.digest))
    }

    /// Whether the answer is a page of rows in the order of an index.
    pub fn is_ordered_page(&self, def: &TableDef, access: RowAccess<'_>, visibility: Option<&str>) -> bool {
        let Shape::Rows { order, after, .. } = &self.query.shape else { return false; };
        !self.query.reads_expiry() && self.query.staged.is_empty()
            && crate::read::ordered_rows_admitted(&self.query.predicate, visibility, access)
            && ordered_row_plan(def, &self.query, order, after.as_ref()).is_some()
    }

    /// Whether a comparison reads the answer again from index sections ([`Self::replays`]) and not from every selected row.
    pub fn replays_sections(&self, def: &TableDef, access: RowAccess<'_>, visibility: Option<&str>) -> bool {
        self.requires_local_signed_replay() || self.is_ordered_page(def, access, visibility)
    }

    /// Whether the sections of `source` give this answer at `cut`. An ordered page is read by the code that serves one, so
    /// it costs what the page cost, and not what the places hold.
    pub async fn replays<S: RankedPageSource>(
        &self, source: &S, cut: TimedCut, defined: &Defined, places: &BTreeSet<Vec<u8>>, budget: &mut S::Budget, access: RowAccess<'_>,
    ) -> Result<bool> {
        let answer = match self.query.shape {
            Shape::Rows { .. } => replay_ordered(source, cut, defined, &self.query, self.spans_places, places, budget, access).await?,
            _ => replay_ranked(source, cut, defined, &self.query, places, budget, access).await?,
        };
        self.agrees_signed_answer(&answer)
    }

    /// Ordered section pages and spatial pages count candidates before the residual predicate.
    pub fn reads_ordered_candidates(&self, def: &TableDef, access: RowAccess<'_>, visibility: Option<&str>) -> bool {
        recorded_answer_step::reads_ordered_candidates_check(
            self.is_ordered_page(def, access, visibility),
            Self::is_spatial_shape(&self.query.shape),
        )
    }

    fn agrees_spatial<'a>(
        &'a self, def: &TableDef, rows: impl Iterator<Item = ReplaySlice<'a>>, time: Timestamp,
        access: RowAccess<'a>, visibility: Option<&'a str>,
    ) -> Result<bool> {
        let mut probe = SpatialProbe::new(def, &self.query).map_err(|_| AnswerReadToken::invalid())?;
        probe.cover();
        let mut state = Workspace::unlimited();
        let mut window = self.query.spatial_replay_window(self.witness.cut().basis, def)?;
        for row in admitted_staged_rows(&self.query.staged, time, access, visibility) {
            if let Some(rank) = probe.row_score(row)? { window.add(row, &(), rank, &mut state)?; }
        }
        if probe.is_region() {
            return self.agrees_spatial_region(&mut probe, rows, window, &mut state);
        }

        // A version can survive in disjoint pieces. Meet its cover in the first ring that reaches it.
        let mut pending = BTreeMap::new();
        for (row, position) in rows {
            if !recorded_answer_step::spatial_replay_row_admitted(
                true, self.query.predicate.valid.admits(&row.valid), self.query.staged.edits(&row.key()),
            ) { continue; }
            pending.entry((&row.place, &row.id, position)).or_insert_with(Vec::new).push(row);
        }
        loop {
            let reached: Vec<_> = pending.extract_if(.., |_, pieces| {
                pieces.first().is_some_and(|row| probe.sought_cell(row).is_some())
            }).collect();
            for ((_, _, position), pieces) in reached {
                probe.charge_candidate()?;
                for row in pieces {
                    if let Some(rank) = probe.competitive_score(row, &window)? {
                        window.add_version(row, &(), rank, position, &mut state)?;
                    }
                }
            }
            if pending.is_empty() || !probe.widen(&window) { break; }
        }
        Ok(digest(&Answer::Ranked(window.finish()?))? == Some(self.digest))
    }

    fn agrees_spatial_region<'a>(
        &'a self, probe: &mut SpatialProbe<'_>, rows: impl Iterator<Item = ReplaySlice<'a>>,
        window: crate::query::RankedWindow<'_, ()>, state: &mut Workspace,
    ) -> Result<bool> {
        let heads = rows.filter_map(|(row, position)| {
            let order = (probe.sought_cell(row)?, row.id.clone(), row.place.clone());
            recorded_answer_step::spatial_replay_row_admitted(
                probe.resumes(&order), self.query.predicate.valid.admits(&row.valid), self.query.staged.edits(&row.key()),
            ).then_some(LeafHead { order, entry: (row, position) })
        }).map(Some).collect();
        self.agrees_spatial_region_walk(probe, heads, window, state)
    }

    fn agrees_spatial_region_walk<'a>(
        &'a self, probe: &mut SpatialProbe<'_>, heads: Vec<Option<LeafHead<ReplaySlice<'a>>>>,
        mut window: crate::query::RankedWindow<'_, ()>, state: &mut Workspace,
    ) -> Result<bool> {
        let mut walk = leaf_walk::begin_walk(heads);
        let (mut last, mut cut): (Option<LeafOrder>, _) = (None, None);
        while let Some(LeafHead { order, entry: (row, position) }) = leaf_walk::take_entry(&mut walk, None) {
            // Equal prefixes are contiguous. All versions and pieces share one admission before the residual.
            if last.as_ref() != Some(&order) {
                match probe.meet(&window, leaf_place(&order), last.as_ref().map(leaf_place)) {
                    Met::Taken => {}
                    Met::Behind => break,
                    Met::Left(left) => { cut = Some(left); break; }
                }
                last = Some(order);
            }
            if let Some(rank) = probe.row_score(row)? { window.add_version(row, &(), rank, position, state)?; }
        }
        let page = window.finish_cut(cut)?;
        Ok(digest(&Answer::Ranked(page))? == Some(self.digest))
    }

    /// Rebuild the same signed contribution over the selected current slices.
    /// `members` holds the resolved places of a predicate with memberships. A carry source reads at the predecessor's cut,
    /// independently of the total's expiry clock, and only at the places that it is given a test for.
    #[allow(clippy::too_many_arguments)]
    pub fn agrees_total<'a>(
        &self, defined: &Defined, generation: u64, rows: impl Iterator<Item = &'a Row>, members: Option<&BTreeSet<Vec<u8>>>,
        time: Timestamp, access: RowAccess<'_>, visibility: Option<&str>,
        carries: impl FnOnce(&SectionKey, &dyn Fn(&[u8]) -> bool, Timestamp) -> Result<u64>,
        grouped_carries: impl FnOnce(&SectionKey, &dyn Fn(&[u8]) -> bool, &[crate::model::Value], Timestamp, usize) -> Result<WideSummary>,
    ) -> Result<bool> {
        let Shape::Total { index, group, frame } = &self.query.shape else { return Err(AnswerReadToken::invalid()); };
        let def = &defined.def;
        let Some(kind @ IndexKind::Total { sums, overflow, .. }) = def.index(index).map(|index| &index.kind)
            else { return Ok(false); };
        let Some(key) = section_key(def, index, generation) else { return Ok(false); };
        let Some(target) = index_targets(defined, generation, time.0).find(|target| target.key == key) else { return Ok(false); };
        let live_at = self.clock_at_ordering(time);
        let Some(basis) = TotalBasis::new(kind, &self.query.predicate, members, *frame, live_at, access, visibility)
            else { return Ok(false); };
        self.agrees_total_fold(target, &basis, key, group, sums.len(), overflow, rows, access, visibility, carries, grouped_carries)
    }

    #[allow(clippy::too_many_arguments)]
    fn agrees_total_fold<'a>(
        &self,
        target: rtdb_index::derive::IndexTarget<'_, crate::model::ColumnDef>,
        basis: &TotalBasis<'_>,
        key: SectionKey,
        group: &[crate::model::Value],
        sums_len: usize,
        overflow: &rtdb_index::total::Overflow,
        rows: impl Iterator<Item = &'a Row>,
        access: RowAccess<'_>,
        visibility: Option<&str>,
        carries: impl FnOnce(&SectionKey, &dyn Fn(&[u8]) -> bool, Timestamp) -> Result<u64>,
        grouped_carries: impl FnOnce(&SectionKey, &dyn Fn(&[u8]) -> bool, &[crate::model::Value], Timestamp, usize) -> Result<WideSummary>,
    ) -> Result<bool> {
        let mut summary = WideSummary::zero(sums_len);
        Self::fold_total_rows(target, basis, group, rows, access, visibility, &mut summary)?;
        self.agrees_total_carries(basis, key, group, sums_len, overflow, summary, carries, grouped_carries)
    }

    fn fold_total_rows<'a>(
        target: rtdb_index::derive::IndexTarget<'_, crate::model::ColumnDef>,
        basis: &TotalBasis<'_>,
        group: &[crate::model::Value],
        rows: impl Iterator<Item = &'a Row>,
        access: RowAccess<'_>,
        visibility: Option<&str>,
        summary: &mut WideSummary,
    ) -> Result<()> {
        let mut entries = Vec::new();
        for row in rows.filter(|row| basis.counts(row) && access.admits(visibility.and_then(|column| row.scope_label(column)))) {
            let range = crate::index_projection::total_group_range(&row.place, group).ok_or_else(AnswerReadToken::invalid)?;
            let slice = (row.valid.from, row.valid.to.unwrap_or(i64::MAX));
            let image = Image { row: row.clone(), version: VersionId { iid: [0; 16], system_from: 0, version: 0, ordinal: 0 } };
            signed(&target, (0, 0), &image, Sign::Plus, &[slice], true, &mut entries);
            for entry in entries.drain(..).filter(|entry| entry.key.starts_with(&range.0)) {
                *summary = summary.add(&entry.signed_summary());
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn agrees_total_carries(
        &self,
        basis: &TotalBasis<'_>,
        key: SectionKey,
        group: &[crate::model::Value],
        sums_len: usize,
        overflow: &rtdb_index::total::Overflow,
        mut summary: WideSummary,
        carries: impl FnOnce(&SectionKey, &dyn Fn(&[u8]) -> bool, Timestamp) -> Result<u64>,
        grouped_carries: impl FnOnce(&SectionKey, &dyn Fn(&[u8]) -> bool, &[crate::model::Value], Timestamp, usize) -> Result<WideSummary>,
    ) -> Result<bool> {
        let window = basis.window();
        let carried = |place: &[u8]| basis.carries_at(place);
        let kept = match basis.carry {
            Carry::Nothing => 0,
            Carry::Count => carries(&key, &carried, Timestamp(window.to))?,
            Carry::Groups => {
                summary = summary.add(&grouped_carries(&key, &carried, group, Timestamp(window.to), sums_len)?);
                0
            }
        };
        self.finish_total_answer(summary, kept, overflow)
    }

    fn finish_total_answer(
        &self, summary: WideSummary, kept: u64, overflow: &rtdb_index::total::Overflow,
    ) -> Result<bool> {
        let answer = total::finish(summary, *overflow).and_then(|total| {
            let count = total::add_kept(total.count, kept)?;
            Ok(Answer::<(Row, ())>::Total { count, sums: total.sums })
        });
        match answer {
            Ok(answer) => Ok(digest(&answer)? == Some(self.digest)),
            Err(error) if error.is(&Kind::Incorrect(IncorrectKind::NumericValueOutOfRange)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub fn record_parts(&self) -> Result<(AnswerHandle, Vec<u8>, Vec<u8>)> {
        let operands = (self.query.predicate.filter.as_ref(), &self.query.shape, &self.query.staged, &self.query.section_after);
        let recipe = if let Some(summary) = &self.live_summary {
            let mut recipe = Vec::with_capacity(256);
            recipe.extend_from_slice(LIVE_AGGREGATE_RECIPE);
            witness_encoding().with_limit((AnswerRecipeToken::MAX_BYTES - LIVE_AGGREGATE_RECIPE.len()) as u64)
                .serialize_into(&mut recipe, &(operands, summary)).map_err(|_| AnswerReadToken::invalid())?;
            recipe
        } else {
            let mut recipe = Vec::with_capacity(256);
            recipe.extend_from_slice(RECIPE_ENCODING);
            witness_encoding().with_limit((AnswerRecipeToken::MAX_BYTES - RECIPE_ENCODING.len()) as u64)
                .serialize_into(&mut recipe, &operands).map_err(|_| AnswerReadToken::invalid())?;
            recipe
        };
        let held = RecordedBodyRef {
            witness: &self.witness, recipe: recipe_digest(&recipe), digest: self.digest, spans_places: self.spans_places, erasure: &self.erasure,
        };
        let mut bytes = Vec::with_capacity(512);
        if witness_reads_held_images(&self.witness) {
            bytes.extend_from_slice(HELD_ERASURE_PREMISE);
        }
        bytes.extend_from_slice(match recorded_answer_step::recorded_body_tag_kind(
            self.aggregate_page, self.live_summary.is_some(),
        ) {
            recorded_answer_step::BodyTagKind::AggregatePage => AGGREGATE_PAGE_ENCODING,
            recorded_answer_step::BodyTagKind::LiveAggregate => LIVE_AGGREGATE_ENCODING,
            recorded_answer_step::BodyTagKind::Ordinary => HELD_ENCODING,
        });
        witness_encoding().serialize_into(&mut bytes, &held).map_err(|_| AnswerReadToken::invalid())?;
        let handle = AnswerHandle::from_body(self.witness.cut().basis.position(), &bytes);
        Ok((handle, bytes, recipe))
    }

    pub fn open_recorded(handle: AnswerHandle, body: &[u8], recipe: &[u8]) -> Result<Self> {
        if recipe.len() > AnswerRecipeToken::MAX_BYTES {
            return Err(AnswerReadToken::invalid());
        }
        let (held, kind) = RecordedBody::open(handle, body)?;
        let aggregate_page = kind == RecordedKind::AggregatePage;
        if held.recipe != recipe_digest(recipe) {
            return Err(AnswerReadToken::invalid());
        }
        let encoding = witness_encoding().with_limit(AnswerRecipeToken::MAX_BYTES as u64);
        let ((filter, shape, staged, section_after), live_summary) = if kind == RecordedKind::LiveAggregate {
            let (operands, summary) = encoding.deserialize(recipe.strip_prefix(LIVE_AGGREGATE_RECIPE).ok_or_else(AnswerReadToken::invalid)?)
                .map_err(|_| AnswerReadToken::invalid())?;
            (operands, Some(summary))
        } else {
            let operands = encoding.deserialize(recipe.strip_prefix(RECIPE_ENCODING).ok_or_else(AnswerReadToken::invalid)?)
                .map_err(|_| AnswerReadToken::invalid())?;
            (operands, None)
        };
        let mut predicate = held.witness.selection().predicate();
        predicate.filter = filter;
        let query = Query { predicate, shape, staged, section_after };
        let indexed = held.witness.footprint().memberships().next().is_some();
        if !holds(&query, indexed, aggregate_page) || query.predicate.has_membership() {
            return Err(AnswerReadToken::invalid());
        }
        Ok(Self {
            query, witness: held.witness, digest: held.digest, spans_places: held.spans_places, erasure: held.erasure, aggregate_page, live_summary,
        })
    }

    /// An authenticated recipe can register the dependency of a committed answer for live matching.
    pub fn into_live_witness(
        mut self, check_erasure: impl FnOnce(&AnswerErasure, Version) -> Result<()>,
    ) -> Result<(WitnessEvidence<WitnessSelection, SummaryWitness>, Option<crate::filter::Filter>)> {
        check_erasure(&self.erasure, self.witness.cut().basis.version())?;
        if !self.query.staged.is_empty() || matches!(self.query.shape, Shape::InstantSeries { .. }) {
            return Err(AnswerReadToken::invalid());
        }
        if let Some((section, summary)) = self.live_summary {
            self.witness.footprint_mut().restore_live_summary(section, summary)?;
        }
        let cut = self.witness.cut().system_time;
        let instant = self.query.predicate.expiry_instant(cut);
        if recorded_answer_step::should_update_live_at(instant.0, cut.0) {
            self.witness.footprint_mut().set_live_at(instant);
        }
        Ok((self.witness, self.query.predicate.filter))
    }

    /// Validates the live dependency after its custody and optional recipe have been authenticated.
    pub fn open_live_witness(
        handle: AnswerHandle, body: &[u8], recipe: Option<&[u8]>, check_erasure: impl FnOnce(&AnswerErasure, Version) -> Result<()>,
    ) -> Result<(WitnessEvidence<WitnessSelection, SummaryWitness>, Option<crate::filter::Filter>)> {
        match recipe {
            Some(recipe) => Self::open_recorded(handle, body, recipe)?.into_live_witness(check_erasure),
            None => Ok((Self::open_held_membership_witness(handle, body, check_erasure)?, None)),
        }
    }

    /// An indexed PlaceSet can register its committed ranges directly from its handle.
    fn open_held_membership_witness(
        handle: AnswerHandle, body: &[u8], check_erasure: impl FnOnce(&AnswerErasure, Version) -> Result<()>,
    ) -> Result<WitnessEvidence<WitnessSelection, SummaryWitness>> {
        let (held, kind) = RecordedBody::open(handle, body)?;
        if kind == RecordedKind::LiveAggregate || held.witness.footprint().memberships().next().is_none()
        {
            return Err(AnswerReadToken::invalid());
        }
        check_erasure(&held.erasure, held.witness.cut().basis.version())?;
        Ok(held.witness)
    }
}

fn decode_recorded_body(body: &[u8]) -> Result<(RecordedBody, RecordedKind)> {
    let recorded_erasure = body.strip_prefix(HELD_ERASURE_PREMISE);
    let (held, kind) = decode_tagged_recorded_body(recorded_erasure.unwrap_or(body))?;
    if recorded_erasure.is_some() != held.reads_held_images() { return Err(AnswerReadToken::invalid()); }
    Ok((held, kind))
}

fn decode_tagged_recorded_body(body: &[u8]) -> Result<(RecordedBody, RecordedKind)> {
    let (body, kind) = [
        (HELD_ENCODING, RecordedKind::Ordinary),
        (AGGREGATE_PAGE_ENCODING, RecordedKind::AggregatePage),
        (LIVE_AGGREGATE_ENCODING, RecordedKind::LiveAggregate),
    ].into_iter().find_map(|(tag, kind)| body.strip_prefix(tag).map(|body| (body, kind)))
        .ok_or_else(AnswerReadToken::invalid)?;
    let held: RecordedBody = witness_encoding().with_limit(body.len() as u64).deserialize(body).map_err(|_| AnswerReadToken::invalid())?;
    Ok((held, kind))
}

// The execution route is physical. A distance exclusion is observable even
// when the winner, continuation and total candidate count all stay fixed.
// Whether an earlier page was approximate belongs to the request's cursor.
type VectorReport = (Nearness, bool, F64, u64, u64);

fn vector_report(served: crate::query::VectorServed) -> VectorReport {
    let crate::query::VectorServed { route: _, mode, exact, bound, examined, beyond, after_approximate: _ } = served;
    (mode, exact, bound, examined, beyond)
}

/// A ranked page without what is physical or named elsewhere. The witness holds the footprint. `meta` is the baseline of a
/// maintained watch: a recorded read promises its hits and scores, and no corpus statistics.
fn shown_page<R>(page: &RankedPage<R>) -> (&[(R, F64)], Option<&crate::query::RankedPosition>) {
    let RankedPage { rows, resume, footprint: _, meta: _ } = page;
    let position = resume.as_ref().map(|cursor| {
        let crate::query::RankedCursor { cut: _, generation: _, ranking: _, position } = cursor;
        position
    });
    (rows, position)
}

fn section_position(cursor: &crate::query::SectionCursor) -> &SectionPosition {
    let crate::query::SectionCursor { cut: _, context: _, position } = cursor;
    position
}

/// `query` over the keys that an early page looked at: those up to its cursor, in the page's direction. `None` where the
/// cursor lies inside a row's timeline, or where the query names several places and no filter on ids can say how far it got.
fn through_cursor<R>(query: &Query, answer: &Answer<R>) -> Option<Query> {
    let Answer::Rows { resume: Some(cursor), .. } = answer else { return None; };
    let (key, start) = primary_position(cursor)?;
    let (place, id) = rtdb_value::place::split_key(key)?;
    let places = query.predicate.closed_places()?;
    if !ids_tell_how_far(places.len(), places.contains(place), start) { return None; }
    let descending = matches!(&query.shape, Shape::Rows { order, .. } if order.first().is_some_and(|key| key.descending));
    let mut query = query.clone();
    query.predicate.filter = Some(through(query.predicate.filter.take(), id.to_vec(), descending));
    Some(query)
}

fn digest_ranked<'a, R>(answer: &'a Answer<(Row, R)>) -> Option<AnswerValue<'a>> {
    let value = match answer {
        Answer::Ranked(page) => {
            let (rows, resume) = shown_page(page);
            AnswerValue::Spatial { rows: scored_rows(rows), resume: resume.map(|at| (logical_position(at), at.valid_from)) }
        }
        Answer::Nearest { page, served } => {
            let (rows, resume) = shown_page(page);
            AnswerValue::Vector { rows: scored_rows(rows), resume: resume.map(logical_position), served: vector_report(*served) }
        }
        Answer::Fused { page, served, truncated, footprints: _ } => {
            let (rows, resume) = shown_page(page);
            AnswerValue::Fused {
                rows: rows.iter().map(|(hit, score)| {
                    let crate::query::FusedHit { table, row: (row, _), ranks } = hit;
                    (table, ProjectedRow::new(row), *score, ranks.as_slice())
                }).collect(),
                resume,
                served: served.iter().map(|served| served.map(vector_report)).collect(),
                truncated,
            }
        }
        _ => return None,
    };
    Some(value)
}

fn digest_summary<'a, R>(answer: &'a Answer<(Row, R)>) -> Option<AnswerValue<'a>> {
    let value = match answer {
        Answer::Count(count) => AnswerValue::Count(*count),
        Answer::Groups(groups) => AnswerValue::Groups(Cow::Borrowed(groups)),
        Answer::SectionAggregate { fragment, resume } => AnswerValue::AggregatePage {
            fragment, position: resume.as_ref().map(section_position),
        },
        Answer::Total { count, sums } => AnswerValue::Total { count: *count, sums },
        other => return digest_ranked(other),
    };
    Some(value)
}

fn digest<R>(answer: &Answer<(Row, R)>) -> Result<Option<Digest>> {
    let value = match answer {
        Answer::Rows { rows, resume } => AnswerValue::Rows {
            rows: rows.iter().map(|(row, _)| ProjectedRow::new(row)).collect(),
            resume,
        },
        Answer::SectionRows { rows, resume } => AnswerValue::SectionRows {
            rows: rows.iter().map(|(row, _)| ProjectedRow::new(row)).collect(),
            position: section_position(resume),
        },
        other => {
            let Some(summary) = digest_summary(other) else { return Ok(None); };
            summary
        }
    };
    value_digest(&value).map(Some)
}

fn scored_rows<R>(rows: &[((Row, R), F64)]) -> Vec<(ProjectedRow<'_>, F64)> {
    rows.iter().map(|((row, _), score)| (ProjectedRow::new(row), *score)).collect()
}

fn logical_position(position: &crate::query::RankedPosition) -> LogicalPosition<'_> {
    let crate::query::RankedPosition { table: _, score, cell, id, place, version: _, ordinal: _, valid_from: _ } = position;
    (*score, *cell, id, place)
}

fn value_digest(value: &AnswerValue<'_>) -> Result<Digest> {
    let mut writer = crate::Sha256Writer::with_prefix(b"rtdb.typed.answer/v1\0");
    witness_encoding().serialize_into(&mut writer, value).map_err(|_| AnswerReadToken::invalid())?;
    Ok(writer.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{filter::{Column, Compare, Filter}, model::Value};
    use crate::{filter::{OrderKey, Predicate}, query::Projection};
    use rtdb_value::coord::Cut;

    #[test]
    fn a_recorded_answer_opens_only_under_its_original_address_and_cut() {
        use rtdb_index_witness::witness::MembershipRange;

        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(40) };
        let selection = WitnessSelection {
            table: TableName::new("app", "docs").unwrap(), places: [b"one".to_vec()].into(),
            families: BTreeSet::new(), valid: ValidSelect::All,
        };
        let query = Query {
            predicate: selection.predicate(), shape: Shape::Count, staged: Default::default(), section_after: None,
        };
        let footprint = DerivedFootprint::place_selection().with_membership(MembershipRange {
            section: SectionKey { table: TableRef::new("app", "registry"), identity: [2; 32], generation: 1 },
            range: (vec![1], vec![2]),
            place: b"registry".to_vec(), family: b"family".to_vec(), arity: 1, member_column: 0, valid: None,
        });
        let answer = RecordedAnswer {
            witness: WitnessEvidence::new(cut, 1, &ScopeFilter::Unrestricted, selection, footprint, cut.system_time),
            query, digest: [1; 32], spans_places: false, erasure: AnswerErasure::default(),
            aggregate_page: false, live_summary: None,
        };
        let (handle, body, recipe) = answer.record_parts().unwrap();
        assert_eq!(RecordedAnswer::open_recorded(handle, &body, &recipe).unwrap(), answer);
        for supplied_recipe in [Some(recipe.as_slice()), None] {
            assert_eq!(RecordedAnswer::open_live_witness(handle, &body, supplied_recipe, |_, _| Ok(())).unwrap().0.cut(), cut);
            for presented in [
                AnswerHandle::from_body(handle.position, b"other body"),
                AnswerHandle::from_body(handle.position + 1, &body),
            ] {
                let invalid = AnswerReadToken::invalid().code;
                assert_eq!(RecordedAnswer::open_recorded(presented, &body, &recipe).unwrap_err().code, invalid);
                assert_eq!(RecordedAnswer::open_live_witness(presented, &body, supplied_recipe, |_, _| Ok(())).unwrap_err().code, invalid);
            }
        }
    }

    #[test]
    fn a_fused_guard_rechecks_only_staged_inputs_live_at_capture() {
        use crate::{
            filter::{Column, Compare, Filter, Predicate}, model::{ValidTime, Value},
            query::{FuseComponent, FuseRank, Projection, Staged},
        };

        let predicate = Predicate {
            table: TableName::new("app", "docs").unwrap(), places: [b"one".to_vec()].into(),
            families: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(b"target".to_vec()) }),
        };
        let staged = Staged::new(vec![Row {
            id: b"only-in-corpus".to_vec(), place: b"one".to_vec(), valid: ValidTime::ALWAYS, expires: Some(40),
            units: BTreeSet::new(), columns: [("body".into(), Value::Utf8("fox".into()))].into(),
        }], Vec::new()).unwrap();
        let component = FuseComponent {
            project: Projection::All,
            predicate: predicate.clone(), rank: FuseRank::Text { index: "words".into(), query: "fox".into() },
            weight: F64(1.0), staged,
        };
        let query = Query {
            predicate,
            shape: Shape::Fuse { components: vec![component.clone(), component], limit: 4, after: None },
            staged: Staged::default(), section_after: None,
        };
        let observation = |system_time| {
            let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time };
            RecordedAnswer {
                witness: WitnessEvidence::new(cut, 1, &ScopeFilter::Unrestricted, (&query.predicate).into(),
                    DerivedFootprint::place_selection(), system_time),
                query: query.clone(), spans_places: false, digest: [0; 32], erasure: AnswerErasure::default(),
                aggregate_page: false, live_summary: None,
            }
        };
        assert!(!observation(Timestamp(39)).staged_expired_at(Timestamp(39), RowAccess::All, None));
        assert!(observation(Timestamp(39)).staged_expired_at(Timestamp(40), RowAccess::All, None));
        assert!(!observation(Timestamp(40)).staged_expired_at(Timestamp(41), RowAccess::All, None));
    }

    #[test]
    fn pre_cutover_held_image_answers_require_a_new_read() {
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(40) };
        let selective = WitnessSelection {
            table: crate::model::retention_hold_definition().table, places: [b"one".to_vec()].into(),
            families: BTreeSet::new(), valid: ValidSelect::All,
        };
        let unit = KeyId::of(b"image-unit");
        let answer = RecordedBody {
            witness: WitnessEvidence::new(cut, 1, &ScopeFilter::Unrestricted, selective,
                DerivedFootprint::place_selection(), cut.system_time),
            recipe: [1; 32], digest: [2; 32], spans_places: false,
            erasure: AnswerErasure { units: [unit].into(), versions: BTreeMap::new() },
        };
        let mut old = HELD_ENCODING.to_vec();
        witness_encoding().serialize_into(&mut old, &answer).unwrap();
        assert!(recorded_erasure(&old).is_err());
        assert!(is_recorded_body(&old));
        assert!(recorded_erasure_for_purge(&old).unwrap().is_none());
        let former = [b"rtdb.held-answer.hold-generation\x01".as_slice(), &old].concat();
        assert!(!is_recorded_body(&former));
        assert!(recorded_erasure(&former).is_err());

        let current = [HELD_ERASURE_PREMISE, &old].concat();
        assert!(is_recorded_body(&current));
        let (_, erasure) = recorded_erasure(&current).unwrap();
        assert!(erasure.intersects(|closed| *closed == unit, |_, _| false));
        assert_eq!(recorded_erasure_for_purge(&current).unwrap(), Some((cut, erasure)));
    }

    #[test]
    fn purge_refuses_malformed_recognized_answer_bodies() {
        for body in [HELD_ENCODING.to_vec(), [HELD_ERASURE_PREMISE, HELD_ENCODING].concat()] {
            assert!(is_recorded_body(&body));
            assert!(recorded_erasure_for_purge(&body).is_err());
        }
    }

    #[test]
    fn projected_row_and_streaming_digest_match_owned_bincode_encoding() {
        use crate::model::{ValidTime, Value};

        let row = Row {
            id: b"row-1".to_vec(),
            place: b"tenant-a".to_vec(),
            units: [b"u1".to_vec(), b"u2".to_vec()].into(),
            valid: ValidTime { from: 10, to: Some(20) },
            expires: Some(99),
            columns: BTreeMap::from([
                ("a".into(), Value::Int64(42)),
                ("b".into(), Value::Null),
                ("c".into(), Value::Utf8("hello".into())),
            ]),
        };
        let mut owned = row.clone();
        owned.columns.retain(|_, value| !value.is_null());
        assert_eq!(
            witness_encoding().serialize(&ProjectedRow::new(&row)).unwrap(),
            witness_encoding().serialize(&owned).unwrap(),
        );

        #[derive(Serialize)]
        enum OwnedAnswerValue<'a> {
            Rows { rows: Vec<Row>, resume: &'a Option<Keyset> },
        }
        let resume = Some(Keyset(vec![Value::Id(b"row-1".to_vec())]));
        let owned_bytes = witness_encoding()
            .serialize(&OwnedAnswerValue::Rows { rows: vec![owned], resume: &resume })
            .unwrap();
        let expected: Digest = Sha256::new_with_prefix(b"rtdb.typed.answer/v1\0")
            .chain_update(owned_bytes)
            .finalize()
            .into();
        let actual = digest(&Answer::Rows { rows: vec![(row, ())], resume }).unwrap().unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn an_early_page_is_recorded_up_to_its_cursor_only_where_ids_can_say_how_far() {
        let predicate = Predicate {
            table: TableName::new("app", "orders").unwrap(), places: [b"p".to_vec()].into(), families: BTreeSet::new(),
            valid: ValidSelect::All, filter: None,
        };
        let rows = |descending| Shape::Rows {
            project: Projection::All, order: vec![OrderKey { column: Column::Id, descending }], limit: 2, after: None,
        };
        let query = |predicate: &Predicate, shape| Query {
            predicate: predicate.clone(), shape, staged: Default::default(), section_after: None,
        };
        let position = |start: Option<i64>| Answer::<()>::Rows {
            rows: Vec::new(),
            resume: Some(Keyset([Value::Binary(rtdb_value::place::row_key(b"p", b"k"))].into_iter()
                .chain(start.map(Value::Timestamp)).collect())),
        };
        let bound = |op| Filter::Compare { column: Column::Id, op, value: Value::Id(b"k".to_vec()) };
        let filter = |query: &Query, start| through_cursor(query, &position(start)).map(|query| query.predicate.filter.unwrap());

        assert_eq!(filter(&query(&predicate, rows(false)), None), Some(bound(Compare::Le)));
        assert_eq!(filter(&query(&predicate, rows(true)), Some(i64::MAX)), Some(bound(Compare::Ge)));
        assert_eq!(filter(&query(&predicate, rows(false)), Some(7)), None, "the cursor lies inside a row's timeline");

        let paid = Filter::IsNull(Column::Field("due".into()));
        let one = Predicate { filter: Some(paid.clone()), ..predicate.clone() };
        assert_eq!(filter(&query(&one, rows(false)), None), Some(Filter::And(vec![paid.clone(), bound(Compare::Le)])));
        let many = Predicate { filter: Some(Filter::And(vec![paid.clone()])), ..predicate.clone() };
        assert_eq!(filter(&query(&many, rows(false)), None), Some(Filter::And(vec![paid, bound(Compare::Le)])));

        let two = Predicate { places: [b"p".to_vec(), b"q".to_vec()].into(), ..predicate };
        assert_eq!(filter(&query(&two, rows(false)), None), None);
    }

    #[test]
    fn primary_rows_with_system_from_does_not_record_answer_witness() {
        use std::sync::Arc;
        use crate::{
            filter::{Predicate, ValidSelect},
            model::{TableDef, TableName, ValidMode},
            query::{Projection, Query, Shape},
            read::TypedAnswer,
        };

        let def = TableDef {
            table: TableName::new("app", "orders").unwrap(),
            columns: Vec::new(),
            indexes: Vec::new(),
            valid_mode: ValidMode::None,
            expires: false,
            place_by: None,
        };
        let query = Query {
            predicate: Predicate {
                table: def.table.clone(),
                places: [b"p".to_vec()].into(),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: None,
            },
            shape: Shape::PrimaryRows {
                project: Projection::All,
                limit: 16,
                after: None,
                include_system_from: true,
            },
            staged: Default::default(),
            section_after: None,
        };
        let answer = TypedAnswer {
            def: Arc::new(def),
            visibility_column: None,
            uncovered_fields: BTreeSet::new(),
            answer: Answer::Rows { rows: Vec::new(), resume: None },
            section_footprint: None,
            series_digest: None,
            row_erasure: Some(RowEvidence::default()),
            count_contributors: None,
            row_system_from: Some(Vec::new()),
        };
        let cut = TimedCut { basis: Cut::new([1; 16], 1), system_time: Timestamp(10) };
        assert!(RecordedAnswer::capture(cut, 1, &ScopeFilter::Unrestricted, &query, &answer).unwrap().is_none());

        let selection = WitnessSelection::from(&query.predicate);
        let forged = RecordedAnswer {
            witness: WitnessEvidence::new(
                cut,
                1,
                &ScopeFilter::Unrestricted,
                selection,
                DerivedFootprint::place_selection().into_answer_ranges(),
                cut.system_time,
            ),
            query,
            digest: [1; 32],
            spans_places: false,
            erasure: AnswerErasure::default(),
            aggregate_page: false,
            live_summary: None,
        };
        let (handle, body, recipe) = forged.record_parts().unwrap();
        assert!(RecordedAnswer::open_recorded(handle, &body, &recipe).is_err());
    }
}

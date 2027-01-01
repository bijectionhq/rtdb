//! Plans place router changes off the writer task using the existing signed section and row read paths.

use std::{
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    sync::Arc,
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_index::{activation_step, generation::{RouterGeneration, RouterGenerationId, RouterGenerationState, RouterScope, router_section_identity}, projection::VersionId};
use rtdb_fold_persisted::{HeadState, erasure::masked_router_sections, index::{Repair, SectionDerivation, declarations_at, derive::version_of, repaired_sections_at, section_coverage, sql::SqlDerivation, visit_sections}, persisted::{ReadKey, first_surviving_version_at_or_after, prefetch}};
use rtdb_catalog::Admission;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_format_keys::vector_index_spec::{VECTOR_KIND, routing_components};
use rtdb_storage_encoding::{index_key::{KeyRange, split_ordered_component}, ordered::StructFields};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::{coord::{Cut, TimedCut, Version}, id::Iid};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{id::TableRef, value::Value as StoredValue}};
use sha2::{Digest, Sha256};

use super::{cells, derive::{RowHistories, TypedDerivation, registry_definitions}, routers::{RouterCalibrationCommit, RouterChange, RouterCommit, RouterSample, RouterTraining}};
use rtdb_fold_persisted::router_rows::{committed_routers, decode_generation, router_row_id};
use rtdb_index::generation::{router_generations_table, router_models_table};
use rtdb_index::{router::{invalid_record as invalid_router_record, CommittedRouter, MAX_CALIBRATION_SAMPLE, RouterCalibration}, derive::sliced_entry_key};
use rtdb_read::filter::ValidSelect;
use rtdb_typed_index::index_projection::section_keys;
use rtdb_schema::model::{Defined, UNITS, Value};
use {rtdb_storage_encoding::key_id::KeyId, crate::record_effect::whole_table};

use rtdb_index::{projection::{Kind, SQL_VECTOR_EXCEPTIONS, vector_flat_range}, router::FLAT_POPULATION, section::{EraseMask, IndexRead, Section, SectionKey, ValidSlice}};
#[path = "router_maintenance_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod router_maintenance_step;
use router_maintenance_step::{self as step, EntryKind, Phase, SampleStep, StagedStep};

const SAMPLE_LIMIT: usize = 4096;
/// How many models one record erases. Its decision reads each of them, some 40 kB at 1,536 dimensions and 32 B for each unit
/// that trained it, so a record needs a few megabytes, less than one training.
const MODELS_AT_ONCE: usize = 32;
/// About what one more place costs a count of the places, beside its name.
const PLACE_BYTES: u64 = 96;
/// How long a place stays without a model after an erase took one, in microseconds. A run of erases then costs one training.
/// Until the place is trained again its searches read the flat section, as before its first model.
const RETRAIN_PAUSE_MICROS: u32 = 15 * 60 * 1_000_000;

#[derive(Default)]
struct Population {
    rows: usize,
    sample: BinaryHeap<([u8; 32], VersionId)>,
}

impl Population {
    fn add(&mut self, version: VersionId, limit: usize, admission: &mut Admission) -> Result<()> {
        self.rows = step::count_row(self.rows);
        let point = (sample_priority(&version), version);
        match self.next_sample(&point, limit) {
            SampleStep::Take => {
                admission.charge(2 * std::mem::size_of_val(&point) as u64)?;
                self.sample.push(point);
            }
            SampleStep::Replace => if let Some(mut worst) = self.sample.peek_mut() { *worst = point; },
            SampleStep::Leave => {}
        }
        Ok(())
    }

    fn next_sample(&self, point: &([u8; 32], VersionId), limit: usize) -> SampleStep {
        step::sample_step(self.sample.len(), limit, self.sample.peek().is_some_and(|worst| point < worst))
    }
}

/// The next step of one generation at a head.
pub enum GenerationStep {
    Commit(RouterCommit),
    Calibrate(Box<CalibrationTarget>),
    AwaitingFlush,
    /// It serves with a calibration of its own, or with that of another owner where its own can no longer be measured.
    Finished,
    /// It serves its place no more and never will, so the place needs another model.
    Spent,
    /// Nothing to do at this head.
    Waits,
}

/// The training of one place at a head.
pub enum TrainingStep {
    Commit(RouterCommit),
    /// The table has rows that no file holds yet.
    AwaitingFlush,
    /// The place needs no model.
    Flat,
}

/// The places with a generation, as the lifecycle rows tell them. A mask of the lineage can hide a generation's model, and
/// then it counts as gone.
pub struct RouterPlaces {
    /// Each generation that is neither tainted nor retired, with its phase.
    standing: BTreeMap<RouterGenerationId, RouterGenerationState>,
    /// When an erase last took the model of each place, as far as that model's retirement is still to come.
    taken: BTreeMap<RouterScope, i64>,
}

impl RouterPlaces {
    pub async fn read(head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let snapshot = head.snapshot();
        let iids = snapshot.iids(&router_models_table());
        let masked = masked_router_sections(snapshot.lineage_erasures());
        let mut places = Self { standing: BTreeMap::new(), taken: BTreeMap::new() };
        for (generation, written) in lifecycles(head, buffers, memory).await? {
            places.note(&generation, written, |id| Ok(masked.contains(&router_section_identity(iids.of(&router_row_id(id)?)))))?;
        }
        Ok(places)
    }

    /// Adds one generation as its lifecycle row tells it. `hidden` says whether a mask of the lineage hides its model.
    fn note(
        &mut self, generation: &RouterGeneration, written: Timestamp, hidden: impl FnOnce(&RouterGenerationId) -> Result<bool>,
    ) -> Result<()> {
        let id = generation.id();
        match generation.state() {
            RouterGenerationState::Tainted { .. } => {
                let at = self.taken.entry(id.scope.clone()).or_insert(i64::MIN);
                *at = (*at).max(written.0);
            }
            RouterGenerationState::Retired { .. } => {}
            state => if !hidden(id)? { self.standing.insert(id.clone(), state); },
        }
        Ok(())
    }
}

/// What this process has read of the active generations, so that no later pass reads their models again.
#[derive(Default)]
pub struct RouterProgress {
    /// The restore under which it was read. Another one can undo a calibration, and the models are then read again.
    restored: Option<rtdb_storage_encoding::coord::Version>,
    /// Whether each generation still serves its place.
    read: BTreeMap<RouterGenerationId, bool>,
}

impl RouterProgress {
    /// The generations of `places` that can have a step, the staged ones first. What is known of a generation that is gone
    /// is forgotten.
    pub fn unread(&mut self, head: &HeadState, places: &RouterPlaces) -> Vec<RouterGenerationId> {
        let restored = head.meta.last_restore_marker();
        if self.restored != restored { *self = Self { restored, read: BTreeMap::new() }; }
        self.read.retain(|id, _| places.standing.contains_key(id));
        let (staged, active): (Vec<_>, Vec<_>) = places.standing.iter().filter(|(id, _)| !self.read.contains_key(*id))
            .partition(|(_, state)| **state == RouterGenerationState::Staged);
        staged.into_iter().chain(active).map(|(id, _)| id.clone()).collect()
    }

    pub fn record(&mut self, id: RouterGenerationId, serves: bool) { self.read.insert(id, serves); }

    /// The places that have a model or will have one. A generation that no pass has read yet counts as serving.
    pub fn maintained(&self, places: &RouterPlaces) -> BTreeSet<RouterScope> {
        places.standing.keys().filter(|id| step::may_serve(self.read.get(*id).copied())).map(|id| id.scope.clone()).collect()
    }
}

/// The vector indexes at one head.
struct VectorIndexes {
    typed: TypedDerivation,
    sql: SqlDerivation,
}

impl VectorIndexes {
    async fn at(head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let (cut, registry) = (head.cut(), cells::definitions());
        let definitions = if head.snapshot().contains_table(&registry) {
            let mut admission = Admission::read(memory)?;
            let reads = prefetch(head, buffers, &BTreeSet::from([whole_table(&registry)]), cut, &mut admission).await?;
            registry_definitions(reads.range(&registry, &[], &[])?.iter().flat_map(|(_, events)| events))?
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            typed: TypedDerivation { cut_time: cut.system_time, definitions: Arc::new(definitions) },
            sql: SqlDerivation::at(&head.meta, head.snapshot(), cut.basis.version(), cut.system_time, None)?,
        })
    }

    fn projections(&self, head: &HeadState) -> Result<Vec<VectorProjection<'_>>> {
        let mut projections = sql_vectors(head)?;
        for defined in self.typed.definitions.values() {
            let Some(definition) = head.meta.definition_at_version(&defined.def.table.table_ref(), head.cut().basis.version()) else { continue };
            projections.extend(section_keys(&defined.def, definition.generation).filter_map(|(_, projection, section)| {
                let Kind::Vector { column, dimensions, .. } = projection.kind else { return None; };
                Some(VectorProjection { section, column, dimensions: usize::from(dimensions), image: SampleImage::Typed(defined) })
            }));
        }
        Ok(projections)
    }

    fn derivation(&self, image: SampleImage<'_>) -> &dyn SectionDerivation {
        match image {
            SampleImage::Typed(_) => &self.typed,
            SampleImage::Sql => &self.sql,
        }
    }
}

/// The generation and projection whose exact cohort the owner will hold at activation.
pub struct CalibrationTarget {
    router: CommittedRouter,
    activated_at: rtdb_storage_encoding::coord::Version,
    source: CalibrationSource,
    column: String,
}

enum CalibrationSource {
    Typed { definition: Defined, derivation: TypedDerivation },
    Sql(SqlDerivation),
}

impl CalibrationSource {
    /// `definition` is that of a typed index, and `None` for one of SQL.
    fn of(definition: Option<Defined>, sql: SqlDerivation, cut_time: Timestamp) -> Self {
        match definition {
            Some(definition) => Self::Typed {
                derivation: TypedDerivation {
                    cut_time, definitions: Arc::new(BTreeMap::from([(definition.def.table.clone(), definition.clone())])),
                },
                definition,
            },
            None => Self::Sql(sql),
        }
    }

    fn parts(&self) -> (&dyn SectionDerivation, SampleImage<'_>) {
        match self {
            Self::Typed { definition, derivation } => (derivation, SampleImage::Typed(definition)),
            Self::Sql(derivation) => (derivation, SampleImage::Sql),
        }
    }
}

#[derive(Clone, Copy)]
enum SampleImage<'a> {
    Typed(&'a Defined),
    Sql,
}

struct VectorProjection<'a> {
    section: SectionKey,
    image: SampleImage<'a>,
    column: String,
    dimensions: usize,
}

impl VectorProjection<'_> {
    fn matches(&self, scope: &RouterScope) -> bool {
        step::same_section(
            self.section.table == scope.table, self.section.identity == scope.projection, self.section.generation, scope.table_generation,
        )
    }
}

fn sql_vectors<'a>(head: &HeadState) -> Result<Vec<VectorProjection<'a>>> {
    let version = head.cut().basis.version();
    let mut vectors = Vec::new();
    for declaration in declarations_at(&head.meta, version).into_iter().filter(|declaration| declaration.kind == VECTOR_KIND) {
        let Some(definition) = head.meta.definition_at_version(&declaration.table, version) else { continue; };
        for target in rtdb_fold_persisted::index::sql::targets(&declaration, definition.generation)? {
            vectors.push(sql_vector(target.key, target.projection.kind)?);
        }
    }
    Ok(vectors)
}

/// The vector projection of one target of a vector declaration. Another kind is a fault of the record.
fn sql_vector<'a>(section: SectionKey, kind: Kind) -> Result<VectorProjection<'a>> {
    let Kind::Vector { column, dimensions, .. } = kind else { return Err(invalid_router_record()); };
    Ok(VectorProjection { section, image: SampleImage::Sql, column, dimensions: usize::from(dimensions) })
}

impl CalibrationTarget {
    pub fn activation(&self) -> rtdb_storage_encoding::coord::Version {
        self.activated_at
    }

    /// The scope of the generation it calibrates.
    pub fn scope(&self) -> &rtdb_index::generation::RouterScope { &self.router.generation.id().scope }

    /// Measures the calibration from the rows `owns_row` holds, by iid, at the activation cut: the measuring owner's own rows
    /// (SHARD-v2 R57 §3: calibration is per owner), every row at N = 1.
    pub async fn measure(
        self, head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
        owns_row: &(dyn Fn([u8; 16]) -> bool + Sync), cancelled: impl Fn() -> bool,
    ) -> Result<Option<RouterCalibrationCommit>> {
        let (cut, key) = (self.activation_cut(head), self.section());
        let resident = resident_at(head, &key.table).await?;
        let range = vector_flat_range(&self.scope().place);
        let (derivation, image) = self.source.parts();
        let held = repaired_sections_at(
            resident.snapshot(), buffers, &key, &range, cut.basis.position(), Repair { memory, derivation },
        ).await?;
        let mut sample_memory = Admission::read(memory)?;
        let Some(sample) = sample_section(
            &held.read(), &range, cut.system_time.0, MAX_CALIBRATION_SAMPLE, &mut sample_memory, owns_row, &cancelled,
        )? else { return Ok(None) };
        let mut admission = Admission::read(memory)?;
        let points = sample_rows(
            &resident, cut, buffers, memory, &key.table, image, &self.column, self.router.model.dimensions(),
            sample, &mut admission, &cancelled,
        ).await?;
        points.map(|points| self.calibrated(head, points)).transpose()
    }

    /// The calibration that the sampled `points` give, as this owner commits it at `head`.
    fn calibrated(&self, head: &HeadState, points: Vec<SampledVector>) -> Result<RouterCalibrationCommit> {
        let vectors: Vec<_> = points.iter().map(|(components, _)| components.as_slice()).collect();
        let calibration = RouterCalibration::measure(&self.router.model, self.activation(), &vectors)?;
        Ok(RouterCalibrationCommit {
            basis: head.cut().basis,
            id: self.router.generation.id().clone(),
            calibration,
            units: points.into_iter().flat_map(|(_, units)| units).collect(),
            restored: head.meta.last_restore_marker(),
        })
    }

    /// The cut at which the generation was activated.
    fn activation_cut(&self, head: &HeadState) -> TimedCut {
        TimedCut {
            basis: Cut::new(head.cut().basis.database_id(), self.activation().0),
            system_time: self.router.lifecycle_time,
        }
    }

    fn section(&self) -> SectionKey {
        let scope = self.scope();
        SectionKey { table: scope.table.clone(), identity: scope.projection, generation: scope.table_generation }
    }
}

/// `head` with every file of `table` in memory.
async fn resident_at(head: &HeadState, table: &TableRef) -> Result<HeadState> {
    let missing = head.unresident([table]);
    if missing.is_empty() { Ok(head.clone()) } else { head.make_resident(&missing).await }
}

/// Whether one of `tables` has rows that no file holds yet.
fn has_unflushed<'a>(head: &HeadState, tables: impl IntoIterator<Item = &'a TableRef>) -> bool {
    tables.into_iter().any(|table| head.snapshot().iter_segments(table).next().is_some())
}

/// The rows of a training sample come in the order of this digest.
fn sample_priority(version: &VersionId) -> [u8; 32] {
    Sha256::new_with_prefix(b"rtdb.router.training-sample.v1\0").chain_update(version.iid).finalize().into()
}

/// The vectors of `range` that `owns_row` holds at `now`, with a sample of them. `None` once `cancelled` says so.
fn sample_section(
    read: &IndexRead<'_>, range: &KeyRange, now: i64, limit: usize, admission: &mut Admission,
    owns_row: impl Fn([u8; 16]) -> bool, cancelled: &impl Fn() -> bool,
) -> Result<Option<Population>> {
    let mut population = Population::default();
    for entry in read.scan_valid(range, ValidSelect::At(now).section_window(), now) {
        if cancelled() { return Ok(None); }
        if !owns_row(entry.version.iid) { continue; }
        population.add(entry.version, limit, admission)?;
    }
    Ok(Some(population))
}

/// The next step of the generation `id`: its activation once every file holds its section, and then the calibration at the
/// activation cut. It loads the model of this generation and no other.
pub async fn generation_step(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, id: &RouterGenerationId,
) -> Result<GenerationStep> {
    let Some(router) = committed_router(head, buffers, memory, id).await? else { return Ok(GenerationStep::Spent) };
    match generation_phase(head, &router) {
        Phase::Finished => Ok(GenerationStep::Finished),
        Phase::Spent => Ok(GenerationStep::Spent),
        Phase::Open => open_generation_step(head, buffers, memory, id, router).await,
    }
}

fn generation_phase(head: &HeadState, router: &CommittedRouter) -> Phase {
    // A calibration that another owner measured is a seed here: this owner measures its own (SHARD-v2 R57 section 3).
    let own = router.calibrated_by(head.cut().basis.database_id());
    let lost = router.activation().is_some_and(|at| activation_retired(head, router, at));
    step::phase(own, lost, router.calibration.is_some())
}

/// The next step of a generation that this owner can still activate or calibrate.
async fn open_generation_step(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, id: &RouterGenerationId, router: CommittedRouter,
) -> Result<GenerationStep> {
    let indexes = VectorIndexes::at(head, buffers, memory).await?;
    let Some((column, definition)) = calibrated_column(head, &indexes, &id.scope)? else { return Ok(GenerationStep::Waits) };
    let Some(activated_at) = router.activation() else { return staged_generation_step(head, id, &router).await };
    let source = CalibrationSource::of(definition, indexes.sql, head.cut().system_time);
    Ok(GenerationStep::Calibrate(Box::new(CalibrationTarget { router, activated_at, source, column })))
}

/// The generation `id` with its model, unless one of them is gone.
async fn committed_router(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, id: &RouterGenerationId,
) -> Result<Option<CommittedRouter>> {
    let snapshot = head.snapshot();
    let (lifecycle, models) = (router_generations_table(), router_models_table());
    let row = router_row_id(id)?;
    let (phase, model) = (snapshot.iids(&lifecycle).of(&row), snapshot.iids(&models).of(&row));
    let keys = BTreeSet::from([
        ReadKey::Point { table: lifecycle.clone(), iid: phase }, ReadKey::Point { table: models.clone(), iid: model },
    ]);
    let mut admission = Admission::read(memory)?;
    let reads = prefetch(head, buffers, &keys, head.cut(), &mut admission).await?;
    Ok(committed_routers(&[reads.point(&lifecycle, phase)?], &[reads.point(&models, model)?], snapshot)?.into_iter().next())
}

/// The vector column that `scope` is about, with the definition of its table where that is typed.
fn calibrated_column(head: &HeadState, indexes: &VectorIndexes, scope: &RouterScope) -> Result<Option<(String, Option<Defined>)>> {
    let projection = indexes.projections(head)?.into_iter().find(|projection| projection.matches(scope));
    Ok(projection.map(|projection| {
        let definition = match projection.image {
            SampleImage::Typed(defined) => Some(defined.clone()),
            SampleImage::Sql => None,
        };
        (projection.column, definition)
    }))
}

/// The next step of a generation that is not active yet.
async fn staged_generation_step(head: &HeadState, id: &RouterGenerationId, router: &CommittedRouter) -> Result<GenerationStep> {
    let table = &id.scope.table;
    let resident = resident_at(head, table).await?;
    let coverage = section_coverage(resident.snapshot(), &router.key, resident.cut().basis.position()).counts();
    let unflushed = has_unflushed(head, [&router_generations_table(), table]);
    Ok(match step::staged_step(coverage.complete(), unflushed) {
        StagedStep::Activate => GenerationStep::Commit(RouterCommit {
            basis: head.cut().basis, change: RouterChange::Activate { id: id.clone(), coverage },
        }),
        StagedStep::AwaitFlush => GenerationStep::AwaitingFlush,
        StagedStep::Wait => GenerationStep::Waits,
    })
}

/// The places that hold more vectors than a flat search reads and have no model, except `maintained`. A place whose model
/// an erase took waits for [`RETRAIN_PAUSE_MICROS`].
///
/// It counts the vectors of each place one file at a time and reads no row. An erased version can still count, so
/// [`training_step`] counts the place again. An index that cannot be counted now stops no other one, and its failure is
/// answered beside the places.
pub async fn untrained_places(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, places: &RouterPlaces, maintained: &BTreeSet<RouterScope>,
    cancelled: impl Fn() -> bool,
) -> Result<(Vec<RouterScope>, Option<Anomaly>)> {
    let (mut untrained, mut failed) = (Vec::new(), None);
    let indexes = VectorIndexes::at(head, buffers, memory).await?;
    for projection in indexes.projections(head)? {
        if cancelled() { break; }
        match populations(head, buffers, memory, &indexes, &projection).await {
            Ok(populations) => {
                let large = large_places(&projection.section, populations);
                untrained.extend(without_model(large, places, maintained, head.cut().system_time.0));
            }
            Err(error) => { failed.get_or_insert(error); }
        }
    }
    Ok((untrained, failed))
}

/// Those of the `large` places that no model serves and whose pause after an erase is over at `now`.
fn without_model(
    large: impl Iterator<Item = RouterScope>, places: &RouterPlaces, maintained: &BTreeSet<RouterScope>, now: i64,
) -> impl Iterator<Item = RouterScope> {
    large.filter(move |scope| {
        let rested = activation_step::trains_again(now, places.taken.get(scope).copied(), RETRAIN_PAUSE_MICROS);
        step::needs_model(maintained.contains(scope), rested)
    })
}

/// The places of `section` that hold more vectors than a flat search reads.
fn large_places(section: &SectionKey, populations: BTreeMap<Vec<u8>, i128>) -> impl Iterator<Item = RouterScope> + '_ {
    populations.into_iter().filter(|(_, rows)| !step::searched_flat(*rows, FLAT_POPULATION)).map(move |(place, _)| RouterScope {
        table: section.table.clone(), projection: section.identity, table_generation: section.generation, place,
    })
}

/// How many vectors each place of `projection` holds now. Each section adds what it asserts and takes what it retracts.
async fn populations(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, indexes: &VectorIndexes, projection: &VectorProjection<'_>,
) -> Result<BTreeMap<Vec<u8>, i128>> {
    let cut = head.cut();
    let resident = resident_at(head, &projection.section.table).await?;
    let now = cut.system_time.0;
    let counted = CountedAt { position: cut.basis.position(), window: ValidSelect::At(now).section_window(), now };
    let mut places: BTreeMap<Vec<u8>, i128> = BTreeMap::new();
    let mut admission = Admission::read(memory)?;
    let repair = Repair { memory, derivation: indexes.derivation(projection.image) };
    visit_sections(resident.snapshot(), buffers, &projection.section, counted.position, repair, |section| {
        count_places(section, counted, &mut places, &mut admission)
    }).await?;
    Ok(places)
}

/// The cut and the time at which the vectors of the places are counted.
#[derive(Clone, Copy)]
struct CountedAt {
    position: u64,
    window: ValidSlice,
    now: i64,
}

/// Adds the vectors of one section to those of its places.
fn count_places(section: &Section, at: CountedAt, places: &mut BTreeMap<Vec<u8>, i128>, admission: &mut Admission) -> Result<()> {
    let unmasked = EraseMask::default();
    let read = IndexRead::new(std::slice::from_ref(section), at.position, &unmasked);
    let mut rest = section.entries();
    while let Some(first) = rest.first() {
        let mut seen = 1;
        if let Some(place) = training_place(&first.key)? {
            let range = vector_flat_range(&place);
            seen = step::entries_seen(section.in_range(&range).len());
            add_place(places, admission, place, read.summary_valid(&range, at.window, at.now).rows)?;
        }
        rest = entries_after(rest, seen);
    }
    Ok(())
}

/// The entries behind the first `seen` ones, and none where there are fewer.
fn entries_after<T>(entries: &[T], seen: usize) -> &[T] { entries.get(seen..).unwrap_or_default() }

fn add_place(places: &mut BTreeMap<Vec<u8>, i128>, admission: &mut Admission, place: Vec<u8>, rows: i128) -> Result<()> {
    if let Some(held) = places.get_mut(&place) {
        *held += rows;
    } else {
        admission.charge(step::place_bytes(place.len() as u64, PLACE_BYTES))?;
        places.insert(place, rows);
    }
    Ok(())
}

/// Trains a model for `scope` from the vectors that its place holds at `head`.
pub async fn training_step(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &RouterScope, cancelled: impl Fn() -> bool,
) -> Result<TrainingStep> {
    let indexes = VectorIndexes::at(head, buffers, memory).await?;
    let projections = indexes.projections(head)?;
    let Some(projection) = projections.iter().find(|projection| projection.matches(scope)) else { return Ok(TrainingStep::Flat) };
    if has_unflushed(head, [&scope.table]) { return Ok(TrainingStep::AwaitingFlush); }
    let training = train_place(head, buffers, memory, &indexes, projection, scope, &cancelled).await?;
    Ok(staged_training(head.cut().basis, scope, training))
}

/// The training of one place. `None` where its vectors need no model or cannot be fitted, or once `cancelled` says so.
async fn train_place(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, indexes: &VectorIndexes,
    projection: &VectorProjection<'_>, scope: &RouterScope, cancelled: &impl Fn() -> bool,
) -> Result<Option<RouterTraining>> {
    let resident = resident_at(head, &scope.table).await?;
    let population = population_at(&resident, head.cut(), buffers, memory, indexes, projection, scope, cancelled).await?;
    let Some(population) = population else { return Ok(None) };
    if step::searched_flat(population.rows as i128, FLAT_POPULATION) { return Ok(None); }
    train_population(&resident, buffers, memory, projection, population, cancelled).await
}

fn staged_training(basis: Cut, scope: &RouterScope, training: Option<RouterTraining>) -> TrainingStep {
    training.map_or(TrainingStep::Flat, |training| {
        TrainingStep::Commit(RouterCommit { basis, change: RouterChange::Stage { scope: scope.clone(), training } })
    })
}

/// The vectors that the place of `scope` holds at `cut`, with a sample of them. `None` once `cancelled` says so.
async fn population_at(
    resident: &HeadState, cut: TimedCut, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, indexes: &VectorIndexes,
    projection: &VectorProjection<'_>, scope: &RouterScope, cancelled: &impl Fn() -> bool,
) -> Result<Option<Population>> {
    let range = vector_flat_range(&scope.place);
    let repair = Repair { memory, derivation: indexes.derivation(projection.image) };
    let held = repaired_sections_at(resident.snapshot(), buffers, &projection.section, &range, cut.basis.position(), repair).await?;
    let mut sample_memory = Admission::read(memory)?;
    sample_section(&held.read(), &range, cut.system_time.0, SAMPLE_LIMIT, &mut sample_memory, |_| true, cancelled)
}

/// The models that can hold a row which the history no longer keeps, [`MODELS_AT_ONCE`] of them at most.
///
/// The history does not keep the state that such a model was trained at, and its table was written since or is gone. The model
/// must not outlast the bytes of a row that was deleted or expired. The models of `failed` are left out. The time that the
/// floor follows the window to is told as the first version from it on, so that a version is compared with versions alone.
pub async fn outlived_models(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, failed: &BTreeSet<RouterGenerationId>,
) -> Result<BTreeSet<RouterGenerationId>> {
    if !head.snapshot().contains_table(&router_generations_table()) { return Ok(BTreeSet::new()); }
    let raised = head.meta.floor_version();
    let reached = reached_by_floor(head, buffers).await?;
    standing_models(head, buffers, memory, |id| {
        if failed.contains(id) { return false; }
        activation_step::outlives_rows(id.staged_at.0, raised.0, reached.0, table_changed(head, id))
    }).await
}

/// The first version from the time on that the floor follows the window to.
async fn reached_by_floor(head: &HeadState, buffers: &Arc<BufferPool>) -> Result<Version> {
    let floor = head.catalog().fold().read_floor();
    if floor == Timestamp::MIN { return Ok(Version(0)); }
    let survivor = first_surviving_version_at_or_after(head, buffers, floor).await?;
    Ok(survivor.unwrap_or(head.cut().basis.version()))
}

/// Whether the table of a model was written since the model was staged, or is gone.
fn table_changed(head: &HeadState, id: &RouterGenerationId) -> bool {
    let table = &id.scope.table;
    let stands = head.meta.table(table).is_some_and(|definition| {
        step::table_stands(definition.dropped, definition.generation, id.scope.table_generation)
    });
    !stands || head.may_have_written_since(table, id.staged_at)
}

/// The models that can hold a row which `masks` take, [`MODELS_AT_ONCE`] of them at most. The erases of `masks` are of other
/// databases of the lineage, and `head` does not reflect them yet, so each model here was trained before this database knew of
/// them. The ledger of an erase of rows by their ids names rows and no model of this database. An erase by unit needs none:
/// this database resolves it, and the resolution takes the models.
pub async fn models_under(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, masks: &rtdb_fold_core::erasure::LineageErasures,
) -> Result<BTreeSet<RouterGenerationId>> {
    standing_models(head, buffers, memory, |id| {
        rtdb_domain::typed_tables::untyped_may_write(&id.scope.table) && masks.inherits_erase_of(&id.scope.table)
    }).await
}

/// The models that `goes` names and that this database stores, [`MODELS_AT_ONCE`] of them at most. It reads the lifecycle rows
/// and loads no model, except one that a mask of the lineage names: this database can have written a later version of it.
async fn standing_models(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, goes: impl Fn(&RouterGenerationId) -> bool,
) -> Result<BTreeSet<RouterGenerationId>> {
    let mut standing = BTreeSet::new();
    let masked = masked_router_sections(head.snapshot().lineage_erasures());
    for (generation, _) in lifecycles(head, buffers, memory).await? {
        if !names_model(&generation, &goes) { continue; }
        if !keeps_model(head, buffers, memory, &masked, generation.id()).await? { continue; }
        standing.insert(generation.id().clone());
        if step::names_enough(standing.len(), MODELS_AT_ONCE) { break; }
    }
    Ok(standing)
}

/// Whether `goes` names a generation that still has a model.
fn names_model(generation: &RouterGeneration, goes: &impl Fn(&RouterGenerationId) -> bool) -> bool {
    let gone = matches!(generation.state(), RouterGenerationState::Tainted { .. } | RouterGenerationState::Retired { .. });
    !gone && goes(generation.id())
}

/// Whether this database stores the model of `id`. It reads the model only where one of the `masked` sections is its own.
async fn keeps_model(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, masked: &BTreeSet<[u8; 32]>, id: &RouterGenerationId,
) -> Result<bool> {
    let iid = head.snapshot().iids(&router_models_table()).of(&router_row_id(id)?);
    Ok(!masked.contains(&router_section_identity(iid)) || stores_model(head, buffers, memory, iid).await?)
}

/// Whether this database stores a version of the model at `iid` that no mask of the lineage hides.
async fn stores_model(head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, iid: Iid) -> Result<bool> {
    let table = router_models_table();
    let mut admission = Admission::read(memory)?;
    let keys = BTreeSet::from([ReadKey::Point { table: table.clone(), iid }]);
    let reads = prefetch(head, buffers, &keys, head.cut(), &mut admission).await?;
    let erasures = head.snapshot().lineage_erasures();
    Ok(reads.point(&table, iid)?.iter().any(|event| {
        matches!(event.operation, StoredOperation::Put(_)) && erasures.slot(
            &table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal(),
        ).is_none()
    }))
}

/// Every generation with the time of its lifecycle row. It reads no model.
async fn lifecycles(head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>) -> Result<Vec<(RouterGeneration, Timestamp)>> {
    let lifecycle = router_generations_table();
    if !head.snapshot().contains_table(&lifecycle) { return Ok(Vec::new()); }
    let mut admission = Admission::read(memory)?;
    let reads = prefetch(head, buffers, &BTreeSet::from([whole_table(&lifecycle)]), head.cut(), &mut admission).await?;
    reads.catalog_rows(&lifecycle)?.iter().filter_map(|history| history.first()).filter_map(|event| match &event.operation {
        StoredOperation::Put(cells) => Some(decode_generation(cells).map(|generation| (generation, event.system_from))),
        _ => None,
    }).collect()
}

/// The place of an entry of the flat section, which a training groups by. SQL nulls and residual values share that section and
/// have no training coordinates.
fn training_place(key: &[u8]) -> Result<Option<Vec<u8>>> {
    let (place, body) = sliced_entry_key(key).and_then(split_ordered_component).ok_or_else(invalid_router_record)?;
    let generation = body.first_chunk::<8>().copied().map(u64::from_be_bytes).ok_or_else(invalid_router_record)?;
    match step::entry_kind(generation, SQL_VECTOR_EXCEPTIONS) {
        EntryKind::Vector => Ok(Some(place)),
        EntryKind::Exception => Ok(None),
        EntryKind::Invalid => Err(invalid_router_record()),
    }
}

fn activation_retired(
    head: &HeadState, router: &CommittedRouter, at: rtdb_storage_encoding::coord::Version,
) -> bool {
    step::activation_lost(router.lifecycle_time.0, head.catalog().fold().read_floor().0, at.0, head.meta.floor_version().0)
}

async fn train_population(
    head: &HeadState,
    buffers: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    projection: &VectorProjection<'_>,
    population: Population,
    cancelled: &impl Fn() -> bool,
) -> Result<Option<RouterTraining>> {
    let mut admission = Admission::read(memory)?;
    let Some(held) = sample_rows(
        head, head.cut(), buffers, memory, &projection.section.table, projection.image, &projection.column,
        projection.dimensions, population, &mut admission, cancelled,
    ).await? else { return Ok(None) };
    let samples: Vec<_> = held.iter().map(|(components, units)| RouterSample { components, units }).collect();
    RouterTraining::fit(projection.dimensions, &samples)
}

type SampledVector = (Vec<f32>, BTreeSet<[u8; 32]>);

async fn sample_rows(
    head: &HeadState,
    cut: TimedCut,
    buffers: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    table: &TableRef,
    image: SampleImage<'_>,
    column: &str,
    dimensions: usize,
    population: Population,
    admission: &mut Admission,
    cancelled: &impl Fn() -> bool,
) -> Result<Option<Vec<SampledVector>>> {
    let points = population.sample.into_sorted_vec();
    admission.charge(step::sample_bytes(points.len() as u64, dimensions as u64))?;
    let mut held = Vec::new();
    for batch in points.chunks(32) {
        if cancelled() { return Ok(None); }
        let keys = batch.iter().map(|(_, version)| ReadKey::Point { table: table.clone(), iid: Iid(version.iid) }).collect();
        let mut batch_memory = Admission::read(memory)?;
        let reads = prefetch(head, buffers, &keys, cut, &mut batch_memory).await?;
        for (_, version) in batch {
            let (components, units) = sampled_vector(reads.point(table, Iid(version.iid))?, version, image, column, dimensions)?;
            admission.charge(step::unit_bytes(units.len() as u64))?;
            held.push((components, units));
        }
    }
    Ok(Some(held))
}

/// The vector that `version` of a row holds, among the `events` of the row.
fn sampled_vector(
    events: &[StoredEvent], version: &VersionId, image: SampleImage<'_>, column: &str, dimensions: usize,
) -> Result<SampledVector> {
    let event = events.iter().find(|event| version_of(event) == *version).ok_or_else(invalid_router_record)?;
    let (components, units) = image.sample(event, column)?;
    if components.len() != dimensions { return Err(invalid_router_record()); }
    Ok((components, units))
}

/// The vector and the units of a row of a typed table.
fn typed_sample(defined: &Defined, event: &StoredEvent, stored: &StructFields<StoredValue>, column: &str) -> Result<SampledVector> {
    let Some(StoredValue::Binary(id)) = stored.get("_id") else { return Err(invalid_router_record()); };
    let row = cells::row(defined, id, event.valid_time, stored)?;
    let Some(Value::Vector(components)) = row.columns.get(column) else { return Err(invalid_router_record()); };
    let units = row.units.iter().map(|unit| KeyId::of(unit).0).collect();
    Ok((components.iter().map(|component| component.0).collect(), units))
}

impl SampleImage<'_> {
    fn sample(self, event: &StoredEvent, column: &str) -> Result<SampledVector> {
        let StoredOperation::Put(stored) = &event.operation else { return Err(invalid_router_record()); };
        match self {
            Self::Typed(defined) => typed_sample(defined, event, stored, column),
            Self::Sql => {
                let components = stored.get(column).and_then(routing_components).ok_or_else(invalid_router_record)?;
                let units = rtdb_storage_encoding::key_id::attached(stored.get(UNITS), |unit| KeyId::of(unit).0)
                    .ok_or_else(invalid_router_record)?.into_iter().collect();
                Ok((components, units))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_router_training_reads_the_signed_locality_and_skips_non_numeric_rows() {
        use rtdb_index::{projection::{VersionId, vector_generation_prefix}, section::ValidSlice};
        use rtdb_storage_encoding::id::EntityId;

        let east = EntityId::String("east".into()).handle_bytes();
        let west = EntityId::String("west".into()).handle_bytes();
        let key = |place: &[u8], generation| {
            let mut key = vector_generation_prefix(place, generation);
            VersionId { iid: [1; 16], system_from: 0, version: 1, ordinal: 0 }.encode(&mut key);
            ValidSlice { from: 0, to: 10 }.append(&mut key);
            key
        };
        assert_eq!(training_place(&key(&east, 0)).unwrap(), Some(east.clone()));
        assert_eq!(training_place(&key(&west, 0)).unwrap(), Some(west));
        assert_eq!(training_place(&key(&east, SQL_VECTOR_EXCEPTIONS)).unwrap(), None);
        assert!(training_place(&key(&east, 7)).is_err());
    }

    #[test]
    fn sql_router_samples_use_the_section_projection_and_carry_erasure_units() {
        let unit = vec![2, 4, 6];
        let event = StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid([7; 16]),
            system_from: rtdb_value::timestamp::Timestamp(10),
            commit_position: 0,
            valid_time: rtdb_value::time::Interval::ALL,
            operation: StoredOperation::Put(rtdb_storage_encoding::ordered::StructFields::from([
                ("embedding".into(), StoredValue::List(vec![
                    StoredValue::F64(f64::MAX), StoredValue::F64(-f64::MAX / 2.0),
                ].into())),
                (UNITS.into(), StoredValue::List(vec![StoredValue::Binary(unit.clone())].into())),
            ])),
            recency: None,
        };
        let (components, units) = SampleImage::Sql.sample(&event, "embedding").unwrap();
        assert_eq!(components, [1.0, -0.5]);
        assert_eq!(units, BTreeSet::from([KeyId::of(&unit).0]));
        assert!(SampleImage::Sql.sample(&event, "missing").is_err());
    }

    #[test]
    fn router_maintenance_samples_a_place_independently_of_run_order() {
        let memory = MemoryBudget::new(4 << 20);
        let mut forward_memory = Admission::read(&memory).unwrap();
        let mut reverse_memory = Admission::read(&memory).unwrap();
        let mut forward = Population::default();
        let mut reverse = Population::default();
        let rows = SAMPLE_LIMIT + 73;
        let version = |i: usize| VersionId {
            iid: (i as u128).to_be_bytes(),
            system_from: i as i64, version: 0,
            ordinal: 0,
        };
        for i in 0..rows {
            forward.add(version(i), SAMPLE_LIMIT, &mut forward_memory).unwrap();
            reverse
                .add(version(rows - i - 1), SAMPLE_LIMIT, &mut reverse_memory)
                .unwrap();
        }
        assert_eq!(forward.rows, rows);
        assert_eq!(reverse.rows, rows);
        assert_eq!(forward.sample.len(), SAMPLE_LIMIT);
        assert_eq!(
            forward.sample.into_sorted_vec(),
            reverse.sample.into_sorted_vec()
        );
    }
}
